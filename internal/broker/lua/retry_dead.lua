-- Move a dead-lettered job back to its queue with a fresh attempt budget.
-- KEYS[1] job hash   KEYS[2] dead zset   KEYS[3] scheduled zset
-- ARGV: id, now_ms
if redis.call('ZREM', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('HSET', KEYS[1], 'status', 'queued', 'attempts', 0, 'run_at', ARGV[2], 'updated_at', ARGV[2], 'lease_token', 0)
redis.call('ZADD', KEYS[3], ARGV[2], ARGV[1])
return 1
