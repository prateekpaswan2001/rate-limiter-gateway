#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>

namespace ratelimiter {

// Sliding window counter for one client key.
//
// Fixed windows have a boundary flaw: a client can send `limit` requests at
// the end of one window and `limit` more at the start of the next, doubling
// the rate for a moment. This counter approximates a true sliding window
// with O(1) memory by weighting the previous window:
//
//   estimate = prev_count * (1 - elapsed_fraction_of_current_window)
//            + curr_count
//
// It is an approximation, not an exact log. That is the trade: tiny memory
// and no per-request storage, in exchange for small estimation error.
// NOT thread safe on its own. ShardedLimiter owns the locking.
class SlidingWindowCounter {
public:
    SlidingWindowCounter(std::int64_t limit, std::int64_t window_ms, std::int64_t now_ms)
        : limit_(limit),
          window_ms_(window_ms),
          window_start_ms_(align(now_ms)),
          prev_count_(0),
          curr_count_(0) {}

    // Returns true and records the request when the estimate is below limit.
    bool try_acquire(std::int64_t now_ms) {
        roll(now_ms);
        if (estimate(now_ms) < static_cast<double>(limit_)) {
            ++curr_count_;
            return true;
        }
        return false;
    }

    double estimate(std::int64_t now_ms) {
        roll(now_ms);
        const double elapsed_fraction =
            static_cast<double>(now_ms - window_start_ms_) / static_cast<double>(window_ms_);
        const double weight = std::max(0.0, 1.0 - elapsed_fraction);
        return static_cast<double>(prev_count_) * weight + static_cast<double>(curr_count_);
    }

    std::int64_t limit() const { return limit_; }
    std::int64_t window_ms() const { return window_ms_; }

private:
    std::int64_t align(std::int64_t now_ms) const {
        return (now_ms / window_ms_) * window_ms_;
    }

    void roll(std::int64_t now_ms) {
        const std::int64_t current_start = align(now_ms);
        if (current_start == window_start_ms_) {
            return;
        }
        if (current_start == window_start_ms_ + window_ms_) {
            prev_count_ = curr_count_;  // moved exactly one window forward
        } else {
            prev_count_ = 0;  // idle for more than one window, history expired
        }
        curr_count_ = 0;
        window_start_ms_ = current_start;
    }

    std::int64_t limit_;
    std::int64_t window_ms_;
    std::int64_t window_start_ms_;
    std::int64_t prev_count_;
    std::int64_t curr_count_;
};

}  // namespace ratelimiter
