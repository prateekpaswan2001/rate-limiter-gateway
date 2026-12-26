#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "ratelimiter/token_bucket.hpp"

namespace ratelimiter {

// Minimal Redis client for exactly one job: running the token bucket Lua
// script with EVALSHA, falling back to EVAL on NOSCRIPT.
//
// It speaks RESP (the Redis wire protocol) over a plain TCP socket, with no
// external dependency. One client object owns one connection and is NOT
// thread safe; use one per thread, or guard it with a mutex. The gateway
// uses a small pool.
//
// Failure policy is the caller's choice. try_acquire returns false on
// transport failure and leaves `decision` untouched, so the gateway can
// decide to fail open (allow traffic when Redis is down, protecting
// availability) or fail closed (protect the quota). The gateway defaults
// to fail open and says so in its log line, because a limiter outage
// should not become a full API outage.
class RedisClient {
public:
    RedisClient(std::string host, std::uint16_t port, std::string lua_script);
    ~RedisClient();

    RedisClient(const RedisClient&) = delete;
    RedisClient& operator=(const RedisClient&) = delete;

    bool connect();
    bool connected() const { return fd_ >= 0; }
    void close();

    // Runs the token bucket script for `key`. Returns false on transport
    // or protocol failure.
    bool try_acquire(const std::string& key, double capacity, double refill_per_second,
                     double cost, Decision& decision);

private:
    bool send_command(const std::vector<std::string>& args);
    bool read_line(std::string& line);
    bool read_exact(std::size_t bytes, std::string& out);
    bool read_reply(Decision& decision, bool& noscript);
    bool eval(bool use_sha, const std::string& key, double capacity, double refill_per_second,
              double cost, Decision& decision, bool& noscript);

    std::string host_;
    std::uint16_t port_;
    std::string lua_script_;
    std::string script_sha_;
    int fd_ = -1;
    std::string read_buffer_;
};

}  // namespace ratelimiter
