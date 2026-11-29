-- Record a failed attempt: retry later with backoff, or dead-letter when out of attempts.
-- KEYS[1] job hash   KEYS[2] inflight zset   KEYS[3] scheduled zset   KEYS[4] dead zset   KEYS[5] counters hash
-- ARGV: lease_token, id, now_ms, error, retry_at_ms
local f = redis.call('HMGET', KEYS[1], 'status', 'lease_token', 'attempts', 'max_attempts')
if f[1] ~= 'running' or f[2] ~= ARGV[1] then return -1 end
redis.call('ZREM', KEYS[2], ARGV[2])
redis.call('HDEL', KEYS[1], 'lease_until')
if tonumber(f[3]) >= tonumber(f[4]) then
  redis.call('HSET', KEYS[1], 'status', 'dead', 'last_error', ARGV[4], 'updated_at', ARGV[3])
  redis.call('ZADD', KEYS[4], ARGV[3], ARGV[2])
  redis.call('HINCRBY', KEYS[5], 'dead', 1)
  return 1
end
redis.call('HSET', KEYS[1], 'status', 'queued', 'last_error', ARGV[4],
  'updated_at', ARGV[3], 'run_at', ARGV[5])
redis.call('ZADD', KEYS[3], ARGV[5], ARGV[2])
redis.call('HINCRBY', KEYS[5], 'retried', 1)
return 0
