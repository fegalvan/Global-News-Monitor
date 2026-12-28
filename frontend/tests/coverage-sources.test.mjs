import assert from 'node:assert/strict'
import test from 'node:test'
import { sourceBreakdown } from '../src/coverageSources.ts'

test('a repeated URL contributes differently to the two source shares', () => {
  const rows = sourceBreakdown({
    unique_urls: 50, linked_records: 200,
    domains: [
      { domain: 'a.example', articles: 40, records: 120 },
      { domain: 'b.example', articles: 10, records: 80 },
    ],
  })
  assert.deepEqual(rows.map(({ domain, urlShare, recordShare }) => [domain, urlShare, recordShare]), [
    ['a.example', '80.0%', '60.0%'],
    ['b.example', '20.0%', '40.0%'],
  ])
})

test('the remainder reconciles the named hosts to both sample totals', () => {
  const domains = Array.from({ length: 8 }, (_, index) => ({
    domain: `host${index}.example`, articles: 10, records: 20,
  }))
  const rows = sourceBreakdown({ unique_urls: 120, linked_records: 250, domains })
  assert.equal(rows.length, 9)
  assert.deepEqual(rows.at(-1), {
    domain: null, articles: 40, records: 90, urlShare: '33.3%', recordShare: '36.0%',
  })
  assert.equal(domains.length, 8)
})

test('empty samples have no rows and small positive shares never read as zero', () => {
  assert.deepEqual(sourceBreakdown({ unique_urls: 0, linked_records: 0, domains: [] }), [])
  const domains = [{ domain: 'one.example', articles: 1, records: 1 }]
  assert.equal(sourceBreakdown({ unique_urls: 20000, linked_records: 20000, domains })[0].urlShare, '<0.1%')
})
