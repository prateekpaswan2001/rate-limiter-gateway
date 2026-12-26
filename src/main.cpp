// Rate limiter gateway: a small HTTP front door that enforces a per-client
// token bucket before a request reaches the real API.
//
// Modes:
//   local (default)  in-process sharded limiter, one instance owns quotas
//   redis            quotas shared across instances through Redis + Lua
//
// Usage:
//   gateway [--port 8080] [--capacity 20] [--refill 10]
//           [--redis-host 127.0.0.1] [--redis-port 6379]
//           [--lua scripts/token_bucket.lua]
//
// Client identity: X-Api-Key header when present, else source IP.
// Responses: 200 with X-RateLimit-Remaining, or 429 with Retry-After.
// GET /health bypasses the limiter.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cctype>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "ratelimiter/clock.hpp"
#include "ratelimiter/redis_client.hpp"
#include "ratelimiter/sharded_limiter.hpp"

namespace {

struct Config {
    std::uint16_t port = 8080;
    double capacity = 20.0;
    double refill_per_second = 10.0;
    std::string redis_host;  // empty means local mode
    std::uint16_t redis_port = 6379;
    std::string lua_path = "scripts/token_bucket.lua";
    int worker_threads = 8;
};

std::string to_lower(std::string text) {
    for (char& c : text) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return text;
}

std::string trim(const std::string& text) {
    const std::size_t first = text.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return "";
    }
    const std::size_t last = text.find_last_not_of(" \t\r\n");
    return text.substr(first, last - first + 1);
}

struct Request {
    std::string method;
    std::string path;
    std::string api_key;
};

bool parse_request(const std::string& raw, Request& request) {
    std::istringstream stream(raw);
    std::string line;
    if (!std::getline(stream, line)) {
        return false;
    }
    std::istringstream first_line(line);
    std::string version;
    if (!(first_line >> request.method >> request.path >> version)) {
        return false;
    }
    while (std::getline(stream, line)) {
        line = trim(line);
        if (line.empty()) {
            break;
        }
        const std::size_t colon = line.find(':');
        if (colon == std::string::npos) {
            continue;
        }
        const std::string name = to_lower(trim(line.substr(0, colon)));
        if (name == "x-api-key") {
            request.api_key = trim(line.substr(colon + 1));
        }
    }
    return true;
}

void send_response(int fd, int status, const std::string& body,
                   const std::vector<std::pair<std::string, std::string>>& headers) {
    const char* reason = status == 200   ? "OK"
                         : status == 429 ? "Too Many Requests"
                                         : "Bad Request";
    std::ostringstream out;
    out << "HTTP/1.1 " << status << ' ' << reason << "\r\n";
    out << "Content-Type: application/json\r\n";
    out << "Content-Length: " << body.size() << "\r\n";
    out << "Connection: close\r\n";
    for (const auto& [name, value] : headers) {
        out << name << ": " << value << "\r\n";
    }
    out << "\r\n" << body;
    const std::string payload = out.str();
    std::size_t sent = 0;
    while (sent < payload.size()) {
        const ssize_t n = ::send(fd, payload.data() + sent, payload.size() - sent, 0);
        if (n <= 0) {
            return;
        }
        sent += static_cast<std::size_t>(n);
    }
}

std::string read_file(const std::string& path) {
    std::ifstream in(path);
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

class Gateway {
public:
    explicit Gateway(Config config) : config_(std::move(config)), local_(config_.capacity, config_.refill_per_second, clock_) {
        if (!config_.redis_host.empty()) {
            const std::string script = read_file(config_.lua_path);
            if (script.empty()) {
                std::cerr << "warning: could not read Lua script at " << config_.lua_path
                          << ", redis mode will fail open\n";
            }
            for (int i = 0; i < config_.worker_threads; ++i) {
                redis_pool_.push_back(std::make_unique<ratelimiter::RedisClient>(
                    config_.redis_host, config_.redis_port, script));
                redis_locks_.push_back(std::make_unique<std::mutex>());
            }
        }
    }

    ratelimiter::Decision check(const std::string& key) {
        if (redis_pool_.empty()) {
            return local_.try_acquire(key);
        }
        // Round-robin across the pool; each connection guarded by its mutex.
        const std::size_t slot =
            next_slot_.fetch_add(1, std::memory_order_relaxed) % redis_pool_.size();
        std::lock_guard<std::mutex> lock(*redis_locks_[slot]);
        ratelimiter::Decision decision;
        if (redis_pool_[slot]->try_acquire("rl:" + key, config_.capacity,
                                           config_.refill_per_second, 1.0, decision)) {
            return decision;
        }
        // Fail open: a limiter outage must not become an API outage.
        std::cerr << "warning: redis unreachable, failing open for key " << key << "\n";
        return ratelimiter::Decision{true, config_.capacity, 0};
    }

    const Config& config() const { return config_; }

private:
    Config config_;
    ratelimiter::SteadyClock clock_;
    ratelimiter::ShardedLimiter<64> local_;
    std::vector<std::unique_ptr<ratelimiter::RedisClient>> redis_pool_;
    std::vector<std::unique_ptr<std::mutex>> redis_locks_;
    std::atomic<std::size_t> next_slot_{0};
};

void handle_connection(int fd, const std::string& peer_ip, Gateway& gateway) {
    std::string raw;
    char chunk[4096];
    while (raw.find("\r\n\r\n") == std::string::npos && raw.size() < 65536) {
        const ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
        if (n <= 0) {
            ::close(fd);
            return;
        }
        raw.append(chunk, static_cast<std::size_t>(n));
    }
    Request request;
    if (!parse_request(raw, request)) {
        send_response(fd, 400, "{\"error\":\"bad request\"}\n", {});
        ::close(fd);
        return;
    }
    if (request.path == "/health") {
        send_response(fd, 200, "{\"status\":\"ok\"}\n", {});
        ::close(fd);
        return;
    }
    const std::string key = request.api_key.empty() ? peer_ip : request.api_key;
    const ratelimiter::Decision decision = gateway.check(key);
    const std::string remaining = std::to_string(static_cast<long long>(decision.remaining));
    if (decision.allowed) {
        send_response(fd, 200, "{\"status\":\"allowed\",\"key\":\"" + key + "\"}\n",
                      {{"X-RateLimit-Limit", std::to_string(static_cast<long long>(gateway.config().capacity))},
                       {"X-RateLimit-Remaining", remaining}});
    } else {
        const long long retry_seconds = (decision.retry_after_ms + 999) / 1000;
        send_response(fd, 429,
                      "{\"error\":\"rate limited\",\"retry_after_ms\":" +
                          std::to_string(decision.retry_after_ms) + "}\n",
                      {{"X-RateLimit-Limit", std::to_string(static_cast<long long>(gateway.config().capacity))},
                       {"X-RateLimit-Remaining", remaining},
                       {"Retry-After", std::to_string(retry_seconds)}});
    }
    ::close(fd);
}

Config parse_args(int argc, char** argv) {
    Config config;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string flag = argv[i];
        const std::string value = argv[i + 1];
        if (flag == "--port") config.port = static_cast<std::uint16_t>(std::stoi(value));
        else if (flag == "--capacity") config.capacity = std::stod(value);
        else if (flag == "--refill") config.refill_per_second = std::stod(value);
        else if (flag == "--redis-host") config.redis_host = value;
        else if (flag == "--redis-port") config.redis_port = static_cast<std::uint16_t>(std::stoi(value));
        else if (flag == "--lua") config.lua_path = value;
        else if (flag == "--threads") config.worker_threads = std::stoi(value);
        else std::cerr << "ignoring unknown flag " << flag << "\n";
    }
    return config;
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);
    const Config config = parse_args(argc, argv);
    Gateway gateway(config);

    const int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        std::perror("socket");
        return 1;
    }
    int reuse = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(config.port);
    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        std::perror("bind");
        return 1;
    }
    if (::listen(listen_fd, 256) < 0) {
        std::perror("listen");
        return 1;
    }
    std::cout << "gateway listening on port " << config.port << " capacity " << config.capacity
              << " refill " << config.refill_per_second << "/s mode "
              << (config.redis_host.empty() ? "local" : "redis") << "\n";

    // Fixed worker pool over a simple accept loop. Each accepted socket is
    // handed to the next worker round-robin through a shared queue would be
    // the next step; thread-per-connection with a cap is enough to demo and
    // load test the limiter itself, which is the point of this project.
    std::atomic<int> active{0};
    const int max_active = 512;
    while (true) {
        sockaddr_in peer{};
        socklen_t peer_len = sizeof(peer);
        const int fd = ::accept(listen_fd, reinterpret_cast<sockaddr*>(&peer), &peer_len);
        if (fd < 0) {
            continue;
        }
        if (active.load(std::memory_order_relaxed) >= max_active) {
            send_response(fd, 429, "{\"error\":\"server busy\"}\n", {{"Retry-After", "1"}});
            ::close(fd);
            continue;
        }
        char ip_buffer[INET_ADDRSTRLEN] = {0};
        inet_ntop(AF_INET, &peer.sin_addr, ip_buffer, sizeof(ip_buffer));
        active.fetch_add(1, std::memory_order_relaxed);
        std::thread([fd, ip = std::string(ip_buffer), &gateway, &active] {
            handle_connection(fd, ip, gateway);
            active.fetch_sub(1, std::memory_order_relaxed);
        }).detach();
    }
}
