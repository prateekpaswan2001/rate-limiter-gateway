#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "ratelimiter/clock.hpp"
#include "ratelimiter/token_bucket.hpp"

namespace ratelimiter {

// Thread safe per-key token bucket limiter.
//
// The naive design, one unordered_map guarded by one mutex, serialises every
// request from every client through a single lock. This design splits keys
// across N shards by hash. Each shard has its own mutex and map, so requests
// for keys in different shards never block each other. With 64 shards, lock
// contention drops by roughly the shard count for uniformly spread keys.
//
// The one case sharding does not help is a single hot key: all its requests
// land on one shard and serialise there. That is correct behaviour for a
// per-key limit, because the quota check itself must be atomic per key.
//
// Memory note: buckets are created on first sight of a key and kept. A
// production deployment should evict idle keys (for example, erase a bucket
// that has refilled to full and seen no traffic for some minutes, which is
// state-equivalent to never having seen the key). prune_idle() does exactly
// that and is safe to call periodically.
template <std::size_t ShardCount = 64>
class ShardedLimiter {
public:
    ShardedLimiter(double capacity, double refill_per_second, const Clock& clock)
        : capacity_(capacity), refill_per_second_(refill_per_second), clock_(clock) {}

    Decision try_acquire(const std::string& key, double cost = 1.0) {
        Shard& shard = shard_for(key);
        std::lock_guard<std::mutex> lock(shard.mutex);
        const std::int64_t now = clock_.now_ms();
        auto it = shard.buckets.find(key);
        if (it == shard.buckets.end()) {
            it = shard.buckets
                     .emplace(key, TokenBucket(capacity_, refill_per_second_, now))
                     .first;
        }
        return it->second.try_acquire(now, cost);
    }

    // Erase buckets that are full again. A full bucket behaves exactly like
    // a brand new key, so erasing it changes no future decision.
    // Returns how many buckets were erased.
    std::size_t prune_idle() {
        const std::int64_t now = clock_.now_ms();
        std::size_t erased = 0;
        for (Shard& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mutex);
            for (auto it = shard.buckets.begin(); it != shard.buckets.end();) {
                if (it->second.tokens_at(now) >= capacity_) {
                    it = shard.buckets.erase(it);
                    ++erased;
                } else {
                    ++it;
                }
            }
        }
        return erased;
    }

    std::size_t key_count() {
        std::size_t total = 0;
        for (Shard& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mutex);
            total += shard.buckets.size();
        }
        return total;
    }

    static constexpr std::size_t shard_count() { return ShardCount; }

private:
    // alignas(64) keeps each shard on its own cache line. Without it,
    // neighbouring shard mutexes share a line and threads locking
    // different shards still bounce that line between cores (false
    // sharing), which quietly eats the benefit of sharding.
    struct alignas(64) Shard {
        std::mutex mutex;
        std::unordered_map<std::string, TokenBucket> buckets;
    };

    Shard& shard_for(const std::string& key) {
        const std::size_t hash = std::hash<std::string>{}(key);
        return shards_[hash % ShardCount];
    }

    double capacity_;
    double refill_per_second_;
    const Clock& clock_;
    std::array<Shard, ShardCount> shards_;
};

}  // namespace ratelimiter
