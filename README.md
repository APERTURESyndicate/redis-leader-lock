# @aperturesyndicate/redis-leader-lock

Run a scheduled job on exactly one replica when several of them run the same schedule. Each replica calls `withLock` on every tick; the one that gets the lock runs the job, the rest skip that tick.

```sh
npm i @aperturesyndicate/redis-leader-lock ioredis
```

```ts
import Redis from 'ioredis'
import { withLock } from '@aperturesyndicate/redis-leader-lock'

const redis = new Redis(process.env.REDIS_URL!)

setInterval(async () => {
  const { hasRun } = await withLock({ redis, key: 'cleanup', ttlSec: 60 }, async () => {
    await deleteExpiredSessions()
  })
  if (!hasRun) return // another replica handled this tick
}, 60_000)
```

## How it works

- The lock is `SET leader-lock:<key> <owner> EX <ttlSec> NX`. If another holder has it, the call returns `{ hasRun: false }` without waiting.
- Release and renewal are Lua scripts that act only while the stored owner matches, so a replica can never delete or extend a lock it no longer holds.
- If the process dies mid-job, the TTL frees the lock, and the next tick on any replica takes over.

## Long jobs

A lock without renewal holds only for `ttlSec`. If the job outlives it, another replica can take the lock and run the job in parallel. Either pick a TTL well above the worst-case runtime, or turn on renewal:

```ts
await withLock({ redis, key: 'reindex', ttlSec: 30, shouldRenew: true }, async (signal) => {
  for (const batch of batches) {
    if (signal.aborted) return // the lock was lost, so stop before doing double work
    await reindex(batch)
  }
})
```

With `shouldRenew`, the lock is extended every `ttlSec / 3`. If an extension finds that someone else now holds the lock, the signal is aborted.

## API

| | |
|---|---|
| `withLock(opts, fn)` | acquire, run `fn(signal)`, release; `{ hasRun }` |
| `tryAcquireLock(opts, ownerId)` | one attempt, `true` when acquired |
| `extendLock(opts, ownerId)` | reset the TTL if `ownerId` still holds the lock |
| `releaseLock(opts, ownerId)` | delete the lock if `ownerId` still holds it; never throws |
| `lockKey(key)` | the Redis key used for `key` |

`opts`: `redis`, `key`, `ttlSec` (whole seconds, since Redis `EX` takes integers), `ownerId?`, `shouldRenew?`.

Any client with `set(key, value, 'EX', ttl, 'NX')` and `eval(script, keyCount, ...args)` works. That is ioredis's signature; for node-redis, wrap those two calls.

## License

MIT
