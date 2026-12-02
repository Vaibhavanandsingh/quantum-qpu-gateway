-- KEYS[1]=qpu:queue:ready
-- KEYS[2]=qpu:node:{id}:inflight
-- KEYS[3]=ratelimit:{user_id}
-- KEYS[4]=qpu:processing
-- ARGV[1]=lease_expires_at_ms

local pop = redis.pcall('ZPOPMIN', KEYS[1])
if type(pop) ~= 'table' or pop.err then
    return {err = 'DEQUEUE_FAILED'}
end
if pop[1] == nil then
    return {err = 'EMPTY_QUEUE'}
end

local job_id = pop[1]
local original_score = pop[2]

local incr = redis.pcall('INCR', KEYS[2])
if type(incr) == 'table' and incr.err then
    redis.call('ZADD', KEYS[1], original_score, job_id)
    return {err = 'DEQUEUE_FAILED'}
end

local active = redis.pcall('HINCRBY', KEYS[3], 'active_count', 1)
if type(active) == 'table' and active.err then
    redis.call('ZADD', KEYS[1], original_score, job_id)
    redis.call('DECR', KEYS[2])
    return {err = 'DEQUEUE_FAILED'}
end

local leased = redis.pcall('ZADD', KEYS[4], ARGV[1], job_id)
if type(leased) == 'table' and leased.err then
    redis.call('ZADD', KEYS[1], original_score, job_id)
    redis.call('DECR', KEYS[2])
    redis.call('HINCRBY', KEYS[3], 'active_count', -1)
    redis.call('ZREM', KEYS[4], job_id)
    return {err = 'DEQUEUE_FAILED'}
end

return job_id
