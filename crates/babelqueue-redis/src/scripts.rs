//! The Lua scripts of broker-bindings section 1. The zset pop script is Laravel's, with the
//! `pcall` guards of ADR-0033 (the same text as `babelqueue-python`'s `redis_transport.py`); the
//! legacy scripts are section 1.7. They run through [`redis::Script`], which sends `EVALSHA` and
//! loads the script then repeats the call on `NOSCRIPT`.

use std::sync::LazyLock;

use redis::Script;

/// KEYS: ready, notify. ARGV: body. Produce in the zset layout: push and signal.
pub(crate) static PUSH: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
redis.call('rpush', KEYS[1], ARGV[1])
redis.call('rpush', KEYS[2], 1)
",
    )
});

/// KEYS: ready, reserved, notify. ARGV: reserved-until score. Laravel's pop with a `pcall` guard
/// (A1): a body that does not decode, is not an object, whose `attempts` is not a number, or whose
/// re-encode fails (the real `cjson.encode` refuses `inf` and `NaN`, which `cjson.decode` accepts
/// for `1e400`) is reserved raw (member == job). Both the decode and the encode sit inside `pcall`:
/// Redis Lua has no rollback, so nothing after the `LPOP` may raise. Returns `{job, reserved}`.
pub(crate) static RESERVE_ZSET: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local job = redis.call('lpop', KEYS[1])
local reserved = false

if(job ~= false) then
    local ok, decoded = pcall(cjson.decode, job)
    if ok and type(decoded) == 'table' and type(decoded['attempts']) == 'number' then
        decoded['attempts'] = decoded['attempts'] + 1
        local eok, encoded = pcall(cjson.encode, decoded)
        if eok then
            reserved = encoded
        else
            reserved = job
        end
    else
        reserved = job
    end
    redis.call('zadd', KEYS[2], ARGV[1], reserved)
    redis.call('lpop', KEYS[3])
end

return {job, reserved}
",
    )
});

/// KEYS: delayed, reserved. ARGV: reserved member, body to re-queue, available-at score. One atomic
/// hand-back: the reservation leaves `:reserved` and the body appears in `:delayed` (Laravel's
/// release; unconditional, no push + ack fallback).
pub(crate) static RELEASE_ZSET: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
redis.call('zrem', KEYS[2], ARGV[1])
redis.call('zadd', KEYS[1], ARGV[3], ARGV[2])
return true
",
    )
});

/// KEYS: reserved, dead-letter ready, dead-letter notify. ARGV: reserved member, body. Gated
/// dead-letter: only while the member is still reserved does the reservation leave `:reserved` and
/// the body reach the DLQ, in one script. Returns 1 when it wrote, 0 when the reservation was
/// already gone, so a redelivery cannot leave a second copy.
pub(crate) static DEAD_LETTER_ZSET: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('zrem', KEYS[1], ARGV[1]) == 1 then
    redis.call('rpush', KEYS[2], ARGV[2])
    redis.call('rpush', KEYS[3], 1)
    return 1
end
return 0
",
    )
});

/// KEYS: source sorted set, ready, notify. ARGV: floor(now), batch (-1 = all). Moves members whose
/// score is `<= floor(now)`, at most batch of them, in chunks of 100 (for `unpack`), one notify
/// token per moved item. The recovered `:reserved` member is the cjson re-encoded one that already
/// carries `attempts + 1` (the Laravel compatibility exception of section 1.7).
pub(crate) static MIGRATE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local val = redis.call('zrangebyscore', KEYS[1], '-inf', ARGV[1], 'limit', 0, ARGV[2])

if(next(val) ~= nil) then
    redis.call('zremrangebyrank', KEYS[1], 0, #val - 1)

    for i = 1, #val, 100 do
        redis.call('rpush', KEYS[2], unpack(val, i, math.min(i+99, #val)))
        for j = i, math.min(i+99, #val) do
            redis.call('rpush', KEYS[3], 1)
        end
    end
end

return val
",
    )
});

/// KEYS: ready, processing, deadlines. ARGV: deadline score (`+inf` allowed), reservation token.
/// Moves the head to `:processing` and records the deadline member `<token>:<raw>`; returns the raw
/// value (nil when the queue is empty).
pub(crate) static RESERVE_LEGACY: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local raw = redis.call('lmove', KEYS[1], KEYS[2], 'LEFT', 'RIGHT')
if not raw then
    return false
end
redis.call('zadd', KEYS[3], ARGV[1], ARGV[2] .. ':' .. raw)
return raw
",
    )
});

/// KEYS: ready, processing, deadlines. ARGV: floor(now), batch (-1 = all). Expired members whose
/// raw value is still in `:processing` go back to the end of ready (bytes and attempts untouched);
/// every expired member is removed from the deadline set, a malformed one (shorter than 34 bytes or
/// byte 33 not `:`) or an orphan (`LREM` found nothing) only so.
pub(crate) static SWEEP_LEGACY: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local members = redis.call('zrangebyscore', KEYS[3], '-inf', ARGV[1], 'limit', 0, ARGV[2])
local moved = 0
for _, m in ipairs(members) do
    if #m >= 34 and string.byte(m, 33) == 58 then
        local raw = string.sub(m, 34)
        if redis.call('lrem', KEYS[2], 1, raw) == 1 then
            redis.call('rpush', KEYS[1], raw)
            moved = moved + 1
        end
    end
    redis.call('zrem', KEYS[3], m)
end
return moved
",
    )
});

/// KEYS: processing, deadlines. ARGV: token, raw. Gated ack: only the holder of the reservation's
/// own deadline member removes (exactly one copy of) the processing item.
pub(crate) static ACK_LEGACY: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('zrem', KEYS[2], ARGV[1] .. ':' .. ARGV[2]) == 1 then
    redis.call('lrem', KEYS[1], 1, ARGV[2])
    return 1
end
return 0
",
    )
});

/// KEYS: processing, deadlines, destination list. ARGV: token, raw, body. Gated release and
/// dead-letter: after the gate, drop the processing item and push the body to the destination.
pub(crate) static MOVE_LEGACY: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('zrem', KEYS[2], ARGV[1] .. ':' .. ARGV[2]) == 1 then
    redis.call('lrem', KEYS[1], 1, ARGV[2])
    redis.call('rpush', KEYS[3], ARGV[3])
    return 1
end
return 0
",
    )
});

/// KEYS: processing, deadlines. ARGV: token, raw, new body, new deadline score. Gated deferred
/// release of the legacy layout: after the gate, the reservation keeps its place in `:processing`
/// under the new body and a new deadline, so the sweep brings it back to the ready list once the
/// delay has passed (the legacy layout has no delayed set).
pub(crate) static DEFER_LEGACY: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('zrem', KEYS[2], ARGV[1] .. ':' .. ARGV[2]) == 1 then
    redis.call('lrem', KEYS[1], 1, ARGV[2])
    redis.call('rpush', KEYS[1], ARGV[3])
    redis.call('zadd', KEYS[2], ARGV[4], ARGV[1] .. ':' .. ARGV[3])
    return 1
end
return 0
",
    )
});
