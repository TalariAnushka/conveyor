-- Enqueue a job atomically, honouring an optional idempotency key.
-- KEYS[1] job hash   KEYS[2] queue's scheduled zset   KEYS[3] queues set   KEYS[4] idempotency key
-- KEYS[5] queue's counters hash
-- ARGV: id, queue, type, payload, max_attempts, now_ms, run_at_ms, idem_ttl_s, use_idem("1"/"0")
if ARGV[9] == '1' then
  local existing = redis.call('GET', KEYS[4])
  if existing then return {0, existing} end
  redis.call('SET', KEYS[4], ARGV[1], 'EX', ARGV[8])
end
redis.call('HSET', KEYS[1],
  'id', ARGV[1], 'queue', ARGV[2], 'type', ARGV[3], 'payload', ARGV[4],
  'status', 'queued', 'attempts', 0, 'max_attempts', ARGV[5],
  'created_at', ARGV[6], 'updated_at', ARGV[6], 'run_at', ARGV[7], 'lease_token', 0)
redis.call('ZADD', KEYS[2], ARGV[7], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[2])
redis.call('HINCRBY', KEYS[5], 'enqueued', 1)
return {1, ARGV[1]}
