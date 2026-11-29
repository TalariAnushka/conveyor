-- Extend a lease, but only if the caller still owns it (fencing token matches).
-- KEYS[1] job hash   KEYS[2] inflight zset
-- ARGV: lease_token, new_deadline_ms, id
local f = redis.call('HMGET', KEYS[1], 'status', 'lease_token')
if f[1] ~= 'running' or f[2] ~= ARGV[1] then return 0 end
redis.call('ZADD', KEYS[2], 'XX', ARGV[2], ARGV[3])
redis.call('HSET', KEYS[1], 'lease_until', ARGV[2])
return 1
