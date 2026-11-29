-- Mark a job succeeded. Rejected if the lease was lost (stale worker).
-- KEYS[1] job hash   KEYS[2] inflight zset   KEYS[3] counters hash
-- ARGV: lease_token, id, now_ms, result_json, retention_s
local f = redis.call('HMGET', KEYS[1], 'status', 'lease_token')
if f[1] ~= 'running' or f[2] ~= ARGV[1] then return 0 end
redis.call('ZREM', KEYS[2], ARGV[2])
redis.call('HSET', KEYS[1], 'status', 'succeeded', 'result', ARGV[4], 'updated_at', ARGV[3])
redis.call('HDEL', KEYS[1], 'lease_until')
redis.call('HINCRBY', KEYS[3], 'succeeded', 1)
if tonumber(ARGV[5]) > 0 then redis.call('EXPIRE', KEYS[1], ARGV[5]) end
return 1
