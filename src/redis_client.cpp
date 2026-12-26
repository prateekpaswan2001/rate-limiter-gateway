#include "ratelimiter/redis_client.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace ratelimiter {
namespace {

// SHA1 is only needed to compute the script digest for EVALSHA. To avoid a
// crypto dependency, the client asks Redis for the digest with SCRIPT LOAD
// once, then reuses it. See connect().

std::string format_double(double value) {
    // Redis Lua tonumber() accepts plain decimal notation.
    char buffer[64];
    std::snprintf(buffer, sizeof(buffer), "%.6f", value);
    return buffer;
}

}  // namespace

RedisClient::RedisClient(std::string host, std::uint16_t port, std::string lua_script)
    : host_(std::move(host)), port_(port), lua_script_(std::move(lua_script)) {}

RedisClient::~RedisClient() { close(); }

void RedisClient::close() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    read_buffer_.clear();
}

bool RedisClient::connect() {
    close();
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* result = nullptr;
    const std::string port_str = std::to_string(port_);
    if (getaddrinfo(host_.c_str(), port_str.c_str(), &hints, &result) != 0) {
        return false;
    }
    for (addrinfo* rp = result; rp != nullptr; rp = rp->ai_next) {
        fd_ = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd_ < 0) {
            continue;
        }
        if (::connect(fd_, rp->ai_addr, rp->ai_addrlen) == 0) {
            break;
        }
        ::close(fd_);
        fd_ = -1;
    }
    freeaddrinfo(result);
    if (fd_ < 0) {
        return false;
    }
    // Load the script once and remember its SHA for EVALSHA.
    if (!send_command({"SCRIPT", "LOAD", lua_script_})) {
        close();
        return false;
    }
    std::string line;
    if (!read_line(line) || line.empty() || line[0] != '$') {
        close();
        return false;
    }
    const long length = std::stol(line.substr(1));
    if (length < 0 || !read_exact(static_cast<std::size_t>(length) + 2, script_sha_)) {
        close();
        return false;
    }
    script_sha_.resize(static_cast<std::size_t>(length));  // strip trailing CRLF
    return true;
}

bool RedisClient::send_command(const std::vector<std::string>& args) {
    std::string payload = "*" + std::to_string(args.size()) + "\r\n";
    for (const std::string& arg : args) {
        payload += "$" + std::to_string(arg.size()) + "\r\n" + arg + "\r\n";
    }
    std::size_t sent = 0;
    while (sent < payload.size()) {
        const ssize_t n = ::send(fd_, payload.data() + sent, payload.size() - sent, 0);
        if (n <= 0) {
            return false;
        }
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

bool RedisClient::read_exact(std::size_t bytes, std::string& out) {
    while (read_buffer_.size() < bytes) {
        char chunk[4096];
        const ssize_t n = ::recv(fd_, chunk, sizeof(chunk), 0);
        if (n <= 0) {
            return false;
        }
        read_buffer_.append(chunk, static_cast<std::size_t>(n));
    }
    out = read_buffer_.substr(0, bytes);
    read_buffer_.erase(0, bytes);
    return true;
}

bool RedisClient::read_line(std::string& line) {
    std::size_t pos = std::string::npos;
    while ((pos = read_buffer_.find("\r\n")) == std::string::npos) {
        char chunk[4096];
        const ssize_t n = ::recv(fd_, chunk, sizeof(chunk), 0);
        if (n <= 0) {
            return false;
        }
        read_buffer_.append(chunk, static_cast<std::size_t>(n));
    }
    line = read_buffer_.substr(0, pos);
    read_buffer_.erase(0, pos + 2);
    return true;
}

bool RedisClient::read_reply(Decision& decision, bool& noscript) {
    noscript = false;
    std::string line;
    if (!read_line(line) || line.empty()) {
        return false;
    }
    if (line[0] == '-') {  // error reply
        noscript = line.find("NOSCRIPT") != std::string::npos;
        return false;
    }
    if (line[0] != '*') {
        return false;
    }
    const long count = std::stol(line.substr(1));
    if (count != 3) {
        return false;
    }
    // Reply shape from the Lua script: { allowed:int, remaining:bulk, retry:int }
    std::string allowed_line;
    if (!read_line(allowed_line) || allowed_line.empty() || allowed_line[0] != ':') {
        return false;
    }
    decision.allowed = std::stol(allowed_line.substr(1)) == 1;

    std::string remaining_header;
    if (!read_line(remaining_header) || remaining_header.empty() || remaining_header[0] != '$') {
        return false;
    }
    const long length = std::stol(remaining_header.substr(1));
    std::string remaining;
    if (length < 0 || !read_exact(static_cast<std::size_t>(length) + 2, remaining)) {
        return false;
    }
    remaining.resize(static_cast<std::size_t>(length));
    decision.remaining = std::stod(remaining);

    std::string retry_line;
    if (!read_line(retry_line) || retry_line.empty() || retry_line[0] != ':') {
        return false;
    }
    decision.retry_after_ms = std::stol(retry_line.substr(1));
    return true;
}

bool RedisClient::eval(bool use_sha, const std::string& key, double capacity,
                       double refill_per_second, double cost, Decision& decision,
                       bool& noscript) {
    std::vector<std::string> args;
    args.push_back(use_sha ? "EVALSHA" : "EVAL");
    args.push_back(use_sha ? script_sha_ : lua_script_);
    args.push_back("1");  // one key follows
    args.push_back(key);
    args.push_back(format_double(capacity));
    args.push_back(format_double(refill_per_second));
    args.push_back(format_double(cost));
    if (!send_command(args)) {
        noscript = false;
        return false;
    }
    return read_reply(decision, noscript);
}

bool RedisClient::try_acquire(const std::string& key, double capacity, double refill_per_second,
                              double cost, Decision& decision) {
    if (!connected() && !connect()) {
        return false;
    }
    bool noscript = false;
    if (eval(true, key, capacity, refill_per_second, cost, decision, noscript)) {
        return true;
    }
    if (noscript) {
        // Redis restarted or flushed its script cache. EVAL reloads it.
        return eval(false, key, capacity, refill_per_second, cost, decision, noscript);
    }
    close();  // transport is suspect; force reconnect on next call
    return false;
}

}  // namespace ratelimiter
