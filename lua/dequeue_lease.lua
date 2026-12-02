-- KEYS[1] = qpu:queue:ready
-- KEYS[2] = qpu:processing
-- KEYS[3] = qpu:node:{node_id}:inflight
-- KEYS[4] = ratelimit:{user_id}
-- ARGV[1] = lease_expires_at_ms (string)

local popped = redis.call('ZPOPMIN', KEYS[1])
if #popped == 0 then
    return redis.error_reply('ERR_QUEUE_EMPTY')
end

local job_id = popped[1]
redis.call('INCR', KEYS[3])
redis.call('INCR', KEYS[4])
redis.call('ZADD', KEYS[2], ARGV[1], job_id)
return job_id
