import test from 'node:test'
import assert from 'node:assert/strict'
import { sourceMix } from '../src/sourceMix.ts'

const links = (domain, n) => Array.from({ length: n }, (_, i) => ({ domain, url: 'https://' + domain + '/' + i }))

test('inverse concentration equals the host count for equal shares', () => {
  const sample = [...links('a.org', 10), ...links('b.org', 10)]
  assert.equal(sourceMix([...sample, ...sample]).effective, 2)
  assert.equal(sourceMix(links('a.org', 20)).effective, 1)
})

test('counts exact URLs once, combines www and suppresses small samples', () => {
  const sample = [...links('a.org', 10), ...links('www.A.org', 5), ...links('b.org', 5)]
  assert.deepEqual(sourceMix(sample), { n: 20, ranked: [['a.org', 15], ['b.org', 5]], effective: 1.6 })
  assert.equal(sourceMix(sample.slice(1)).effective, null)
  assert.equal(sourceMix([]).effective, null)
})
