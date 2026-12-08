import { randomUUID } from 'node:crypto'

/** The subset of a Redis client the lock needs. ioredis fits as is. */
export interface RedisLikeClient {
  set(key: string, value: string, mode: 'EX', ttlSec: number, condition: 'NX'): Promise<string | null>
  eval(script: string, keyCount: number, ...args: string[]): Promise<unknown>
}

export interface LockOptions {
  redis: RedisLikeClient
  /** Prefixed with `leader-lock:` unless it already starts with it. */
  key: string
  ttlSec: number
  /** Identifies this holder. A random id is generated per `withLock` call when omitted. */
  ownerId?: string
  /**
   * Extend the lock every `ttlSec / 3` while `fn` runs. When an extension fails because another
   * holder took over, the signal passed to `fn` is aborted and `fn` should stop.
   */
  shouldRenew?: boolean
}

const KEY_PREFIX = 'leader-lock:'

const RELEASE_IF_OWNER = `
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
end
return 0
`

const EXTEND_IF_OWNER = `
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("expire", KEYS[1], ARGV[2])
end
return 0
`

export function lockKey(key: string): string {
  return key.startsWith(KEY_PREFIX) ? key : KEY_PREFIX + key
}

export async function tryAcquireLock(opts: LockOptions, ownerId: string): Promise<boolean> {
  return (await opts.redis.set(lockKey(opts.key), ownerId, 'EX', opts.ttlSec, 'NX')) === 'OK'
}

/** Extends the lock only if `ownerId` still holds it. */
export async function extendLock(opts: LockOptions, ownerId: string): Promise<boolean> {
  return Number(await opts.redis.eval(EXTEND_IF_OWNER, 1, lockKey(opts.key), ownerId, String(opts.ttlSec))) === 1
}

/**
 * Releases the lock only if `ownerId` still holds it. Never throws: if the release fails,
 * the TTL frees the lock anyway, and a failed cleanup must not mask the task's own result.
 */
export async function releaseLock(opts: LockOptions, ownerId: string): Promise<void> {
  await opts.redis.eval(RELEASE_IF_OWNER, 1, lockKey(opts.key), ownerId).catch(() => undefined)
}

/**
 * Runs `fn` if this process gets the lock. Returns `{ hasRun: false }` when another holder has it.
 *
 * Without `shouldRenew`, `fn` must finish well within `ttlSec`: once the TTL passes, another
 * holder can acquire the lock and run concurrently.
 */
export async function withLock(
  opts: LockOptions,
  fn: (signal: AbortSignal) => Promise<void>,
): Promise<{ hasRun: boolean }> {
  const ownerId = opts.ownerId ?? randomUUID()
  if (!(await tryAcquireLock(opts, ownerId))) return { hasRun: false }

  const controller = new AbortController()
  const renewal = opts.shouldRenew
    ? setInterval(() => {
        extendLock(opts, ownerId)
          .then((isExtended) => { if (!isExtended) controller.abort(new Error(`lock "${opts.key}" was lost`)) })
          .catch((error: unknown) => controller.abort(error))
      }, Math.max(1, Math.floor((opts.ttlSec * 1000) / 3)))
    : undefined

  try {
    await fn(controller.signal)
  } finally {
    clearInterval(renewal)
    await releaseLock(opts, ownerId)
  }
  return { hasRun: true }
}
