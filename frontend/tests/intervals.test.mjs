import assert from 'node:assert/strict'
import test from 'node:test'
import { activitySeries, periodLink, readSelection, isWeekly, percentage, signedPercent } from '../src/format.ts'

const end = '2026-12-30T17:00:00Z'

test('a complete set of early exports cannot finish a future interval', () => {
  for (const [bucket, start, n] of [['hour', '2026-12-30T16:00Z', 4], ['day', '2026-12-30T00:00Z', 96]]) {
    const window = { start, end: bucket === 'day' ? '2026-12-31T00:00Z' : end }
    const slots = [{ bucket_start: start, completed_exports: n, expected_exports: n }]
    const at = time => activitySeries([], window, bucket, slots, time)[0].count
    assert.equal(at(Date.parse(window.end) - 1), null)
    assert.equal(at(Date.parse(window.end)), 0)
    slots[0].completed_exports--
    assert.equal(at(Date.parse(window.end)), null)
  }
})

test('comparison links pin the matching period, country and category on reload', () => {
  for (const days of [1, 7]) {
    const start = new Date(Date.parse(end) - days * 86400000).toISOString()
    const url = new URL(periodLink({ start, end }, { country: 'CU', category: 'politics' }, 'share-title'), 'https://example.org')
    const saved = readSelection(url.searchParams)
    assert.equal(url.hash, '#share-title')
    assert.equal(saved.country, 'CU')
    assert.equal(saved.category, 'politics')
    assert.equal(isWeekly(saved.custom), days === 7)
    assert.equal(saved.custom.end, '2026-12-30T17:00:00.000Z')
  }
})

test('small changes retain direction and rounding does not imply exact totals', () => {
  assert.equal(signedPercent(0.025), '+<0.1%')
  assert.equal(signedPercent(-0.025), '−<0.1%')
  assert.equal(signedPercent(0), '0%')
  assert.equal(percentage(1, 4000, 1), '<0.1%')
  assert.equal(percentage(3999, 4000, 1), '>99.9%')
  assert.equal(percentage(4000, 4000, 1), '100.0%')
  assert.equal(percentage(0, 4000, 1), '0.0%')
  assert.equal(percentage(0, 0, 1), '—')
})
