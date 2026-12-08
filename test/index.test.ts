import { describe, expect, test } from 'bun:test'
import { extendLock, releaseLock, tryAcquireLock, withLock, type RedisLikeClient } from '../src/index.js'

/** In-memory stand-in that runs the two Lua scripts the lock sends. */
class FakeRedis implements RedisLikeClient {
  readonly store = new Map<string, { value: string; expiresAtMs: number }>()

  read(key: string): string | null {
    const entry = this.store.get(key)
    return entry && entry.expiresAtMs > Date.now() ? entry.value : null
  }

  async set(key: string, value: string, _mode: 'EX', ttlSec: number, _condition: 'NX'): Promise<string | null> {
    if (this.read(key) !== null) return null
    this.store.set(key, { value, expiresAtMs: Date.now() + ttlSec * 1000 })
    return 'OK'
  }

  async eval(script: string, _keyCount: number, key: string, owner: string, ttlSec?: string): Promise<unknown> {
    if (this.read(key) !== owner) return 0
    if (script.includes('expire')) {
      this.store.set(key, { value: owner, expiresAtMs: Date.now() + Number(ttlSec) * 1000 })
      return 1
    }
    this.store.delete(key)
    return 1
  }
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

describe('tryAcquireLock / releaseLock', () => {
  test('a second acquire fails until the holder releases', async () => {
    const opts = { redis: new FakeRedis(), key: 'job', ttlSec: 60 }
    expect(await tryAcquireLock(opts, 'a')).toBe(true)
    expect(await tryAcquireLock(opts, 'b')).toBe(false)
    await releaseLock(opts, 'a')
    expect(await tryAcquireLock(opts, 'b')).toBe(true)
  })

  test('a holder cannot release someone else\'s lock', async () => {
    const opts = { redis: new FakeRedis(), key: 'job', ttlSec: 60 }
    await tryAcquireLock(opts, 'a')
    await releaseLock(opts, 'b')
    expect(await tryAcquireLock(opts, 'b')).toBe(false)
  })

  test('extendLock works only for the holder', async () => {
    const opts = { redis: new FakeRedis(), key: 'job', ttlSec: 60 }
    await tryAcquireLock(opts, 'a')
    expect(await extendLock(opts, 'a')).toBe(true)
    expect(await extendLock(opts, 'b')).toBe(false)
  })

  test('keys get the prefix once', async () => {
    const redis = new FakeRedis()
    await tryAcquireLock({ redis, key: 'job', ttlSec: 60 }, 'a')
    await tryAcquireLock({ redis, key: 'leader-lock:other', ttlSec: 60 }, 'a')
    expect([...redis.store.keys()]).toEqual(['leader-lock:job', 'leader-lock:other'])
  })
})

describe('withLock', () => {
  test('runs fn and releases afterwards', async () => {
    const opts = { redis: new FakeRedis(), key: 'job', ttlSec: 60 }
    let isCalled = false
    expect(await withLock(opts, async () => { isCalled = true })).toEqual({ hasRun: true })
    expect(isCalled).toBe(true)
    expect(await tryAcquireLock(opts, 'next')).toBe(true)
  })

  test('skips fn while another holder has the lock', async () => {
    const opts = { redis: new FakeRedis(), key: 'job', ttlSec: 60 }
    await tryAcquireLock(opts, 'other')
    let isCalled = false
    expect(await withLock(opts, async () => { isCalled = true })).toEqual({ hasRun: false })
    expect(isCalled).toBe(false)
  })

  test('releases when fn throws', async () => {
    const opts = { redis: new FakeRedis(), key: 'job', ttlSec: 60 }
    await expect(withLock(opts, async () => { throw new Error('boom') })).rejects.toThrow('boom')
    expect(await tryAcquireLock(opts, 'next')).toBe(true)
  })

  test('shouldRenew keeps the lock past its TTL', async () => {
    const opts = { redis: new FakeRedis(), key: 'job', ttlSec: 0.15, shouldRenew: true }
    await withLock(opts, async () => {
      await sleep(400)
      expect(await tryAcquireLock(opts, 'intruder')).toBe(false)
    })
  })

  test('shouldRenew aborts the signal when the lock is taken over', async () => {
    const redis = new FakeRedis()
    const opts = { redis, key: 'job', ttlSec: 0.15, shouldRenew: true }
    let signal: AbortSignal | undefined
    await withLock(opts, async (s) => {
      signal = s
      redis.store.set('leader-lock:job', { value: 'intruder', expiresAtMs: Date.now() + 60_000 })
      await sleep(200)
    })
    expect(signal?.aborted).toBe(true)
  })
})
