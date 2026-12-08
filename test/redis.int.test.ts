import { afterAll, describe, expect, test } from 'bun:test'
import Redis from 'ioredis'
import { extendLock, lockKey, releaseLock, tryAcquireLock, withLock } from '../src/index.js'

// Runs the Lua scripts against a real server: REDIS_URL=redis://127.0.0.1:6379 bun test
const url = process.env.REDIS_URL
const redis = url ? new Redis(url) : null
const key = `redis-leader-lock-test:${Date.now()}`

afterAll(async () => {
  if (!redis) return
  await redis.del(lockKey(key))
  redis.disconnect()
})

describe.skipIf(!redis)('against Redis', () => {
  test('only the owner can extend or release', async () => {
    const opts = { redis: redis!, key, ttlSec: 30 }
    expect(await tryAcquireLock(opts, 'a')).toBe(true)
    expect(await extendLock(opts, 'b')).toBe(false)
    await releaseLock(opts, 'b')
    expect(await redis!.get(lockKey(key))).toBe('a')
    expect(await extendLock(opts, 'a')).toBe(true)
    await releaseLock(opts, 'a')
    expect(await redis!.get(lockKey(key))).toBeNull()
  })

  test('renewal holds the lock past its TTL', async () => {
    const opts = { redis: redis!, key, ttlSec: 1, shouldRenew: true }
    const result = await withLock(opts, async (signal) => {
      await new Promise((resolve) => setTimeout(resolve, 2500))
      expect(await tryAcquireLock(opts, 'intruder')).toBe(false)
      expect(signal.aborted).toBe(false)
    })
    expect(result.hasRun).toBe(true)
    expect(await redis!.get(lockKey(key))).toBeNull()
  }, 10_000)
})
