# Distributed Rate Limiter and API Gateway

A per-client token bucket rate limiter in C++20, with an HTTP gateway in
front of it and a distributed mode that shares quotas across gateway
instances through Redis and an atomic Lua script.

Built to answer one question properly: how do you stop one client from
flooding an API, without slowing down every other client, and without the
quota breaking when more than one server is running?

## What is inside

| Piece | File | Idea |
|---|---|---|
| Token bucket | `include/ratelimiter/token_bucket.hpp` | Burst up to capacity, sustained rate capped at refill rate, lazy refill with no background thread |
| Sliding window counter | `include/ratelimiter/sliding_window.hpp` | Weighted previous window, fixes the fixed-window boundary double burst in O(1) memory |
| Sharded limiter | `include/ratelimiter/sharded_limiter.hpp` | 64 shards, one mutex and map per shard, cache-line aligned against false sharing |
| Redis client | `src/redis_client.cpp` | Hand-written RESP client, EVALSHA with EVAL fallback on NOSCRIPT, no external dependency |
| Lua script | `scripts/token_bucket.lua` | Atomic check-and-decrement inside Redis, server-side time so gateway clock drift cannot mint tokens |
| HTTP gateway | `src/main.cpp` | Per-key quota by `X-Api-Key` header or source IP, 200 or 429 with `Retry-After` and `X-RateLimit-*` headers |

## Design decisions

**Token bucket over fixed window.** Fixed windows allow double the limit
across a window boundary. Token bucket allows controlled bursts, which is
what real clients need, while capping the sustained rate. The sliding
window counter is included as the second algorithm, with a test that
proves the boundary case.

**Lazy refill.** Tokens are recomputed from elapsed time when a request
arrives. No timer thread, no periodic sweep, and idle clients cost
nothing. Time comes through an injected `Clock` interface, so tests use a
manual clock and never sleep.

**Sharding over one global lock.** One map plus one mutex serialises every
client through a single lock. Hashing keys across 64 shards means clients
in different shards never block each other. A single hot key still
serialises on its shard, which is correct: the quota check for one key
must be atomic. Shards are cache-line aligned so neighbouring mutexes do
not bounce one cache line between cores.

**Atomicity in Redis via Lua.** In distributed mode the read, refill,
decide and write steps run as one Lua script. Redis executes scripts
single-threaded, so two gateway instances can never both spend the last
token. Time is read from Redis itself, not from gateway machines, so
clock drift between instances cannot create or destroy tokens. Idle
buckets expire with a TTL set to the full-refill time, which is
state-equivalent to deleting them.

**Fail open when Redis is down.** If Redis is unreachable the gateway
allows traffic and logs a warning. A limiter outage should not become a
full API outage. This is a deliberate trade: availability over strict
quota during a Redis failure. Failing closed is a one-line change where
the policy is documented in `redis_client.hpp`.

**Idle key eviction.** Buckets are created on first sight of a key.
`prune_idle()` erases buckets that have refilled to full, because a full
bucket behaves exactly like a new key. Safe to call periodically.

## Measured results

Measured 27 Dec 2026 on a shared 4-thread Linux VM (g++ 13.3, Release
build). Shared VM numbers move between runs, so ranges are reported, and
the bench binary is included so anyone can re-measure.

In-process decisions (`./build/bench`, 10,000 distinct keys):

- Single thread: about 5.5 to 6.3 million decisions/sec across many keys,
  about 9.2 to 9.7 million/sec on one hot key.
- Decision latency, single thread: p50 about 0.2 microseconds,
  p99 under 0.6 microseconds.
- Overshoot check: capacity 10,000, 40,000 concurrent requests from
  8 threads on one hot key, exactly 10,000 allowed. Zero overshoot.
- Multi-thread throughput did not scale past 2 threads on this shared VM.
  That is reported as measured, not hidden. The likely causes are the
  small shared CPU allocation and hash map plus mutex costs dominating a
  decision that only takes about 0.2 microseconds.

HTTP gateway (`python3 bench/load_test.py`, 5,000 requests, concurrency
20, unique key per worker, connection per request):

- 5,000 of 5,000 requests returned 200, about 2,700 requests/sec,
  p50 5.1 ms, p99 41 ms.
- The gateway number is bound by connection churn and the Python load
  client, not by the limiter: one decision costs about 0.2 microseconds
  against about 5 ms of HTTP round trip. Keep-alive connections and an
  epoll event loop are the known next step, listed below.

Rejection path verified by hand: capacity 3, refill 1/sec gives
`200 200 200 429 429`, and the 429 carries `Retry-After: 1` plus
`retry_after_ms` in the JSON body.

## Tests

10 GoogleTest cases, all passing, including:

- burst up to capacity, then rejection with exact retry delay
- continuous refill and capacity cap after long idle
- cost greater than 1
- sliding window blocking the boundary double burst
- independent quotas per key
- zero overshoot with 8 threads racing one hot key
- idle pruning only erasing full buckets

AddressSanitizer and UndefinedBehaviorSanitizer runs pass locally.
GitHub Actions CI runs release, ASan/UBSan and ThreadSanitizer builds,
plus a Redis service-container job that smoke-tests distributed mode end
to end (capacity 3 must give `200 200 200 429 429` through Redis).

Honest status: distributed mode is code-complete and CI-tested against a
real Redis service, but it has not yet been load-tested against Redis
from this machine, because no Redis server was available in the build
environment. No Redis throughput number is claimed until that run exists.

## Build and run

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
./build/test_rate_limiter
./build/bench

# Local mode gateway
./build/gateway --port 8080 --capacity 20 --refill 10
curl -i -H "X-Api-Key: demo" http://127.0.0.1:8080/api/data

# Distributed mode, needs a running Redis
./build/gateway --port 8080 --capacity 20 --refill 10 \
  --redis-host 127.0.0.1 --redis-port 6379 --lua scripts/token_bucket.lua
```

## Known limits and next steps

- Thread-per-connection HTTP with a cap, no keep-alive, no epoll. Fine
  for demonstrating the limiter, not a production proxy.
- No TLS, no upstream proxying yet. The gateway returns a JSON decision
  instead of forwarding, so the limiter behaviour is easy to inspect.
- Hot key throughput is serialised by design. The standard answer at
  larger scale is local approximate limiting with periodic sync to Redis,
  trading exactness for throughput. Not implemented, documented here so
  the trade is explicit.
- Redis connection pool is round-robin with a mutex per connection. A
  per-thread connection would remove that lock.

## Tech

C++20, CMake, GoogleTest, POSIX sockets, Redis, Lua, GitHub Actions.
No external runtime dependencies beyond the standard library and Redis
in distributed mode.
