-- Lease the oldest due job. Runs atomically, so two workers can never get the same job.
-- KEYS[1] scheduled zset   KEYS[2] inflight zset   KEYS[3] fencing-token counter
-- ARGV: now_ms, lease_deadline_ms, worker_id, job_key_prefix
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #ids == 0 then return false end
local id = ids[1]
redis.call('ZREM', KEYS[1], id)
local jk = ARGV[4] .. id
if redis.call('EXISTS', jk) == 0 then return false end -- expired/garbage entry
local token = redis.call('INCR', KEYS[3])
redis.call('HINCRBY', jk, 'attempts', 1)
redis.call('HSET', jk, 'status', 'running', 'lease_token', token,
  'worker_id', ARGV[3], 'updated_at', ARGV[1], 'lease_until', ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[2], id)
return redis.call('HGETALL', jk)
