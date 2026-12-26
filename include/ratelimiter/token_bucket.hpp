#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>

namespace ratelimiter {

struct Decision {
    bool allowed = false;
    double remaining = 0.0;       // tokens left after this decision
    std::int64_t retry_after_ms = 0;  // 0 when allowed
};

// Token bucket for one client key.
//
// The bucket holds up to `capacity` tokens and refills continuously at
// `refill_per_second`. A request costs 1 token by default. Bursts up to
// capacity are allowed, sustained rate is capped at the refill rate.
//
// Refill is lazy: tokens are only recomputed when a request arrives, using
// elapsed time since the last request. No background thread, no timer.
// This class is NOT thread safe on its own. ShardedLimiter owns the locking.
class TokenBucket {
public:
    TokenBucket(double capacity, double refill_per_second, std::int64_t now_ms)
        : capacity_(capacity),
          refill_per_second_(refill_per_second),
          tokens_(capacity),
          last_refill_ms_(now_ms) {}

    Decision try_acquire(std::int64_t now_ms, double cost = 1.0) {
        refill(now_ms);
        if (tokens_ >= cost) {
            tokens_ -= cost;
            return Decision{true, tokens_, 0};
        }
        const double deficit = cost - tokens_;
        const auto retry_ms =
            static_cast<std::int64_t>(std::ceil(deficit / refill_per_second_ * 1000.0));
        return Decision{false, tokens_, retry_ms};
    }

    double tokens_at(std::int64_t now_ms) {
        refill(now_ms);
        return tokens_;
    }

    double capacity() const { return capacity_; }
    double refill_per_second() const { return refill_per_second_; }

private:
    void refill(std::int64_t now_ms) {
        if (now_ms <= last_refill_ms_) {
            return;  // same instant, or clock did not move forward
        }
        const double elapsed_seconds = static_cast<double>(now_ms - last_refill_ms_) / 1000.0;
        tokens_ = std::min(capacity_, tokens_ + elapsed_seconds * refill_per_second_);
        last_refill_ms_ = now_ms;
    }

    double capacity_;
    double refill_per_second_;
    double tokens_;
    std::int64_t last_refill_ms_;
};

}  // namespace ratelimiter
