-- Distributed token bucket, executed atomically inside Redis.
--
-- Why a Lua script: the check and the decrement must be one atomic step.
-- If two gateway instances both read "1 token left" and both allow the
-- request, the quota is overshot. Redis runs scripts single-threaded, so
-- the whole read-refill-decide-write sequence below cannot interleave
-- with another request for the same key.
--
-- Time comes from Redis itself (TIME), not from the gateway machines, so
-- clock drift between gateway instances cannot mint or burn tokens.
--
-- KEYS[1] = bucket key, for example "rl:client-42"
-- ARGV[1] = capacity (max burst)
-- ARGV[2] = refill tokens per second
-- ARGV[3] = cost of this request, usually 1
-- Returns: { allowed (0/1), remaining tokens (string), retry_after_ms }

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_second = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local data = redis.call('HMGET', key, 'tokens', 'updated_ms')
local tokens = tonumber(data[1])
local updated_ms = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  updated_ms = now_ms
end

local elapsed_ms = now_ms - updated_ms
if elapsed_ms > 0 then
  tokens = math.min(capacity, tokens + elapsed_ms / 1000.0 * refill_per_second)
end

local allowed = 0
local retry_after_ms = 0
if tokens >= cost then
  allowed = 1
  tokens = tokens - cost
else
  retry_after_ms = math.ceil((cost - tokens) / refill_per_second * 1000)
end

redis.call('HMSET', key, 'tokens', tokens, 'updated_ms', now_ms)
-- Expire idle buckets. After capacity/refill seconds the bucket would be
-- full anyway, so deleting it changes no future decision.
local ttl_seconds = math.ceil(capacity / refill_per_second) + 1
redis.call('EXPIRE', key, ttl_seconds)

return { allowed, tostring(tokens), retry_after_ms }
