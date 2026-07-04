import { test } from 'node:test'
import assert from 'node:assert/strict'
import { computeStopAt, isExpired, remainingSec } from './stress-timer.js'

test('computeStopAt: durationSec<=0 → 0（不限）', () => {
  assert.equal(computeStopAt(0, 1000), 0)
  assert.equal(computeStopAt(-5, 1000), 0)
  assert.equal(computeStopAt(undefined, 1000), 0)
})

test('computeStopAt: durationSec>0 → now + durationSec*1000', () => {
  assert.equal(computeStopAt(60, 1000), 61000)
  assert.equal(computeStopAt(1, 0), 1000)
})

test('isExpired: stopAt=0（不限）→ 永不过期', () => {
  assert.equal(isExpired(0, 99999), false)
})

test('isExpired: now<stopAt → 未过期；now>=stopAt → 过期', () => {
  assert.equal(isExpired(5000, 4999), false)
  assert.equal(isExpired(5000, 5000), true)
  assert.equal(isExpired(5000, 9999), true)
})

test('remainingSec: stopAt=0 → null（不限）', () => {
  assert.equal(remainingSec(0, 99999), null)
})

test('remainingSec: 未来 → 正秒数；过去 → 0（夹下界）', () => {
  assert.equal(remainingSec(61000, 1000), 60)
  assert.equal(remainingSec(1000, 2000), 0)
})
