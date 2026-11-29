-- Extend a lock only if we still own it. KEYS[1] lock   ARGV: owner, ttl_ms
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
