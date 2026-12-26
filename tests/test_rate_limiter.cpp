#include <gtest/gtest.h>

#include <atomic>
#include <thread>
#include <vector>

#include "ratelimiter/clock.hpp"
#include "ratelimiter/sharded_limiter.hpp"
#include "ratelimiter/sliding_window.hpp"
#include "ratelimiter/token_bucket.hpp"

using namespace ratelimiter;

TEST(TokenBucket, AllowsBurstUpToCapacityThenRejects) {
    TokenBucket bucket(5.0, 1.0, 0);
    for (int i = 0; i < 5; ++i) {
        EXPECT_TRUE(bucket.try_acquire(0).allowed) << "request " << i;
    }
    const Decision sixth = bucket.try_acquire(0);
    EXPECT_FALSE(sixth.allowed);
    EXPECT_EQ(sixth.retry_after_ms, 1000);  // 1 token at 1 token/sec
}

TEST(TokenBucket, RefillsContinuouslyWithElapsedTime) {
    TokenBucket bucket(10.0, 10.0, 0);  // 10 burst, 10 per second
    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(bucket.try_acquire(0).allowed);
    }
    EXPECT_FALSE(bucket.try_acquire(0).allowed);
    // After 300 ms, 3 tokens have refilled.
    EXPECT_TRUE(bucket.try_acquire(300).allowed);
    EXPECT_TRUE(bucket.try_acquire(300).allowed);
    EXPECT_TRUE(bucket.try_acquire(300).allowed);
    EXPECT_FALSE(bucket.try_acquire(300).allowed);
}

TEST(TokenBucket, RefillNeverExceedsCapacity) {
    TokenBucket bucket(4.0, 100.0, 0);
    ASSERT_TRUE(bucket.try_acquire(0).allowed);
    // Idle for a full minute: bucket caps at capacity, not 6000 tokens.
    EXPECT_DOUBLE_EQ(bucket.tokens_at(60000), 4.0);
}

TEST(TokenBucket, CostGreaterThanOne) {
    TokenBucket bucket(10.0, 5.0, 0);
    EXPECT_TRUE(bucket.try_acquire(0, 7.0).allowed);
    EXPECT_FALSE(bucket.try_acquire(0, 7.0).allowed);  // only 3 left
    const Decision later = bucket.try_acquire(800, 7.0);  // +4 tokens = 7
    EXPECT_TRUE(later.allowed);
}

TEST(SlidingWindow, BlocksBoundaryDoubleBurst) {
    // Limit 10 per 1000 ms window. Fixed window would allow 10 at t=999
    // and 10 more at t=1000. Sliding estimate must not.
    SlidingWindowCounter window(10, 1000, 0);
    int allowed = 0;
    for (int i = 0; i < 10; ++i) {
        if (window.try_acquire(999)) ++allowed;
    }
    EXPECT_EQ(allowed, 10);
    int allowed_next = 0;
    for (int i = 0; i < 10; ++i) {
        if (window.try_acquire(1000)) ++allowed_next;
    }
    // Previous window still weighs almost fully at t=1000, so almost
    // nothing new is allowed. Exact bound: estimate starts at 10.
    EXPECT_LE(allowed_next, 1);
}

TEST(SlidingWindow, RecoversAfterWindowPasses) {
    SlidingWindowCounter window(5, 1000, 0);
    for (int i = 0; i < 5; ++i) {
        ASSERT_TRUE(window.try_acquire(0));
    }
    EXPECT_FALSE(window.try_acquire(0));
    // Two windows later all history has expired.
    EXPECT_TRUE(window.try_acquire(2000));
}

TEST(ShardedLimiter, KeysHaveIndependentQuotas) {
    ManualClock clock(0);
    ShardedLimiter<64> limiter(3.0, 1.0, clock);
    EXPECT_TRUE(limiter.try_acquire("alice").allowed);
    EXPECT_TRUE(limiter.try_acquire("alice").allowed);
    EXPECT_TRUE(limiter.try_acquire("alice").allowed);
    EXPECT_FALSE(limiter.try_acquire("alice").allowed);
    // Bob is unaffected by Alice exhausting her quota.
    EXPECT_TRUE(limiter.try_acquire("bob").allowed);
}

TEST(ShardedLimiter, RefillUsesInjectedClock) {
    ManualClock clock(0);
    ShardedLimiter<64> limiter(2.0, 2.0, clock);
    EXPECT_TRUE(limiter.try_acquire("k").allowed);
    EXPECT_TRUE(limiter.try_acquire("k").allowed);
    EXPECT_FALSE(limiter.try_acquire("k").allowed);
    clock.advance_ms(500);  // 1 token back at 2 tokens/sec
    EXPECT_TRUE(limiter.try_acquire("k").allowed);
    EXPECT_FALSE(limiter.try_acquire("k").allowed);
}

TEST(ShardedLimiter, NoOvershootUnderConcurrency) {
    // The core correctness property: with capacity 1000 and no refill
    // during the test, exactly 1000 of 8000 concurrent requests for the
    // same hot key may pass. One more would be a race.
    ManualClock clock(0);  // frozen time, refill never happens
    ShardedLimiter<64> limiter(1000.0, 0.001, clock);
    std::atomic<int> allowed{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < 1000; ++i) {
                if (limiter.try_acquire("hot-key").allowed) {
                    allowed.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(allowed.load(), 1000);
}

TEST(ShardedLimiter, PruneIdleErasesOnlyFullBuckets) {
    ManualClock clock(0);
    ShardedLimiter<64> limiter(5.0, 5.0, clock);
    EXPECT_TRUE(limiter.try_acquire("spent").allowed);
    EXPECT_TRUE(limiter.try_acquire("also-spent").allowed);
    EXPECT_EQ(limiter.key_count(), 2u);
    EXPECT_EQ(limiter.prune_idle(), 0u);  // neither is full yet
    clock.advance_ms(1000);               // both refill to full
    EXPECT_EQ(limiter.prune_idle(), 2u);
    EXPECT_EQ(limiter.key_count(), 0u);
    // A pruned key behaves like a new key: full burst available again.
    for (int i = 0; i < 5; ++i) {
        EXPECT_TRUE(limiter.try_acquire("spent").allowed);
    }
}
