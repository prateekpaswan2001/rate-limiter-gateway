// In-process benchmark for the sharded limiter.
//
// Measures, on this machine:
//   1. Throughput with many distinct keys at 1, 2, 4, 8 threads
//      (shows sharding scaling, since keys spread across shards).
//   2. Throughput on one hot key (shows the serialised worst case).
//   3. Per-decision latency percentiles for the many-key case.
//   4. Overshoot check: allowed count must equal capacity exactly.
//
// Numbers printed here are the only numbers that may go in the README and
// resume. Re-run on the target machine before quoting them.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

#include "ratelimiter/clock.hpp"
#include "ratelimiter/sharded_limiter.hpp"

namespace {

using Clock = std::chrono::steady_clock;

double run_many_keys(int threads, int ops_per_thread, int distinct_keys) {
    ratelimiter::SteadyClock clock;
    // Huge capacity and refill: this measures decision cost, not rejection.
    ratelimiter::ShardedLimiter<64> limiter(1e12, 1e12, clock);
    std::vector<std::string> keys;
    keys.reserve(distinct_keys);
    for (int i = 0; i < distinct_keys; ++i) {
        keys.push_back("client-" + std::to_string(i));
    }
    const auto start = Clock::now();
    std::vector<std::thread> pool;
    for (int t = 0; t < threads; ++t) {
        pool.emplace_back([&, t] {
            for (int i = 0; i < ops_per_thread; ++i) {
                limiter.try_acquire(keys[(i + t * 7919) % distinct_keys]);
            }
        });
    }
    for (auto& thread : pool) thread.join();
    const double seconds =
        std::chrono::duration_cast<std::chrono::duration<double>>(Clock::now() - start).count();
    return static_cast<double>(threads) * ops_per_thread / seconds;
}

double run_hot_key(int threads, int ops_per_thread) {
    ratelimiter::SteadyClock clock;
    ratelimiter::ShardedLimiter<64> limiter(1e12, 1e12, clock);
    const auto start = Clock::now();
    std::vector<std::thread> pool;
    for (int t = 0; t < threads; ++t) {
        pool.emplace_back([&] {
            for (int i = 0; i < ops_per_thread; ++i) {
                limiter.try_acquire("one-hot-key");
            }
        });
    }
    for (auto& thread : pool) thread.join();
    const double seconds =
        std::chrono::duration_cast<std::chrono::duration<double>>(Clock::now() - start).count();
    return static_cast<double>(threads) * ops_per_thread / seconds;
}

void latency_percentiles(int samples, int distinct_keys) {
    ratelimiter::SteadyClock clock;
    ratelimiter::ShardedLimiter<64> limiter(1e12, 1e12, clock);
    std::vector<std::string> keys;
    for (int i = 0; i < distinct_keys; ++i) {
        keys.push_back("client-" + std::to_string(i));
    }
    std::vector<double> micros;
    micros.reserve(samples);
    for (int i = 0; i < samples; ++i) {
        const auto start = Clock::now();
        limiter.try_acquire(keys[i % distinct_keys]);
        const auto end = Clock::now();
        micros.push_back(
            std::chrono::duration_cast<std::chrono::duration<double, std::micro>>(end - start)
                .count());
    }
    std::sort(micros.begin(), micros.end());
    auto pct = [&](double p) {
        const std::size_t idx = static_cast<std::size_t>(p * (micros.size() - 1));
        return micros[idx];
    };
    std::printf("decision latency (single thread, %d keys): p50 %.2f us, p95 %.2f us, p99 %.2f us\n",
                distinct_keys, pct(0.50), pct(0.95), pct(0.99));
}

void overshoot_check() {
    ratelimiter::ManualClock clock(0);
    ratelimiter::ShardedLimiter<64> limiter(10000.0, 0.001, clock);
    std::atomic<int> allowed{0};
    std::vector<std::thread> pool;
    for (int t = 0; t < 8; ++t) {
        pool.emplace_back([&] {
            for (int i = 0; i < 5000; ++i) {
                if (limiter.try_acquire("hot-key").allowed) {
                    allowed.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& thread : pool) thread.join();
    std::printf("overshoot check: capacity 10000, concurrent requests 40000, allowed %d (%s)\n",
                allowed.load(), allowed.load() == 10000 ? "exact, zero overshoot" : "MISMATCH");
}

}  // namespace

int main() {
    std::printf("hardware threads: %u\n", std::thread::hardware_concurrency());
    for (int threads : {1, 2, 4, 8}) {
        const double ops = run_many_keys(threads, 250000, 10000);
        std::printf("many keys (10000), %d thread(s): %.0f decisions/sec\n", threads, ops);
    }
    for (int threads : {1, 4, 8}) {
        const double ops = run_hot_key(threads, 250000);
        std::printf("one hot key, %d thread(s): %.0f decisions/sec\n", threads, ops);
    }
    latency_percentiles(200000, 10000);
    overshoot_check();
    return 0;
}
