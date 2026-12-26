#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

namespace ratelimiter {

// Time source abstraction. Production code uses SteadyClock. Tests use
// ManualClock so refill behaviour is deterministic, with no sleeping.
struct Clock {
    virtual ~Clock() = default;
    // Milliseconds since an arbitrary epoch. Must never go backwards.
    virtual std::int64_t now_ms() const = 0;
};

struct SteadyClock final : Clock {
    std::int64_t now_ms() const override {
        const auto now = std::chrono::steady_clock::now().time_since_epoch();
        return std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
    }
};

struct ManualClock final : Clock {
    explicit ManualClock(std::int64_t start_ms = 0) : now_(start_ms) {}

    std::int64_t now_ms() const override { return now_.load(std::memory_order_relaxed); }

    void advance_ms(std::int64_t delta_ms) { now_.fetch_add(delta_ms, std::memory_order_relaxed); }
    void set_ms(std::int64_t value_ms) { now_.store(value_ms, std::memory_order_relaxed); }

private:
    std::atomic<std::int64_t> now_;
};

}  // namespace ratelimiter
