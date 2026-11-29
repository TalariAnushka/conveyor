-- Reclaim jobs whose lease expired (their worker crashed or stalled).
-- KEYS[1] inflight zset   KEYS[2] scheduled zset   KEYS[3] dead zset   KEYS[4] counters hash
-- ARGV: now_ms, job_key_prefix, limit, retry_at_ms
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[3]))
local requeued, dead = 0, 0
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local jk = ARGV[2] .. id
  local f = redis.call('HMGET', jk, 'attempts', 'max_attempts')
  if f[1] then
    -- lease_token = 0 invalidates the old owner even before the job is re-leased
    if tonumber(f[1]) >= tonumber(f[2]) then
      redis.call('HSET', jk, 'status', 'dead', 'last_error', 'lease expired', 'updated_at', ARGV[1], 'lease_token', 0)
      redis.call('ZADD', KEYS[3], ARGV[1], id)
      dead = dead + 1
    else
      redis.call('HSET', jk, 'status', 'queued', 'last_error', 'lease expired',
        'updated_at', ARGV[1], 'run_at', ARGV[4], 'lease_token', 0)
      redis.call('ZADD', KEYS[2], ARGV[4], id)
      requeued = requeued + 1
    end
    redis.call('HDEL', jk, 'lease_until')
  end
end
if requeued > 0 then redis.call('HINCRBY', KEYS[4], 'reclaimed', requeued) end
if dead > 0 then redis.call('HINCRBY', KEYS[4], 'dead', dead) end
return {requeued, dead}
