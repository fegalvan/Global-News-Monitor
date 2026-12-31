import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  analyzeStories,
  groupRelatedHeadlines,
  latestHeadlines,
  sampleDiversity,
  SAMPLE_LIMIT,
} from '../src/storyAnalysis.ts'

const title = 'Lisbon council approves new river crossing after lengthy debate'
const other = 'Osaka engineers reopen railway bridge after winter repairs'
const baseTime = '2026-12-01T12:00:00Z'

function link(domain, overrides = {}) {
  const path = overrides.path ?? '/article'
  const url = overrides.url ?? `https://${domain}${path}`
  return Object.freeze({
    url,
    domain,
    title: 'title' in overrides ? overrides.title : title,
    latest_record_time: overrides.time ?? baseTime,
    record_count: 'record_count' in overrides ? overrides.record_count : 1,
    category: 'category' in overrides ? overrides.category : 'politics',
    event_label: 'Statement',
    event_code: '010',
    actor1_name: null,
    actor2_name: null,
    gdelt_id: null,
    country_name: 'Unknown',
    geographic_precision: 'unknown',
    location_name: null,
  })
}

test('builds chronological host-pickup timeline and reporting-growth evidence', () => {
  const first = link('alpha.example', { time: '2026-12-01T12:00:00Z', record_count: 2, path: '/1' })
  const repeat = link('www.ALPHA.example', { time: '2026-12-01T12:05:00Z', record_count: 3, path: '/2' })
  const second = link('beta.example', { time: '2026-12-01T12:12:00Z', record_count: 1, path: '/1', category: 'diplomacy' })
  const third = link('gamma.example', { time: '2026-12-01T12:20:00Z', record_count: 4, path: '/1' })
  const input = Object.freeze([third, first, second, repeat])

  const result = analyzeStories(input)
  assert.equal(result.groups.length, 1)
  const [story] = result.groups

  assert.equal(story.hostCount, 3)
  assert.equal(story.urlCount, 4)
  assert.equal(story.recordCount, 10)
  assert.equal(story.recordsPerUrl, 2.5)
  assert.equal(story.spanMinutes, 20)
  assert.equal(story.initialHosts, 1)
  assert.equal(story.hostsAddedAfterStart, 2)
  assert.equal(story.growthLabel, '20 min span')
  assert.deepEqual(story.hosts, ['alpha.example', 'beta.example', 'gamma.example'])
  assert.deepEqual(story.categories, ['diplomacy', 'politics'])
  assert.deepEqual(story.members, [third, second, repeat, first])

  assert.deepEqual(
    story.timeline.map(p => ({
      host: p.host,
      offset: p.offsetMinutes,
      hosts: p.cumulativeHosts,
      urls: p.cumulativeUrls,
      records: p.cumulativeRecords,
      isNewHost: p.isNewHost,
    })),
    [
      { host: 'alpha.example', offset: 0, hosts: 1, urls: 1, records: 2, isNewHost: true },
      { host: 'alpha.example', offset: 5, hosts: 1, urls: 2, records: 5, isNewHost: false },
      { host: 'beta.example', offset: 12, hosts: 2, urls: 3, records: 6, isNewHost: true },
      { host: 'gamma.example', offset: 20, hosts: 3, urls: 4, records: 10, isNewHost: true },
    ],
  )

  // Deterministic across input order
  assert.deepEqual(analyzeStories([...input].reverse()), result)
})

test('labels simultaneous batch groups accurately without artificial spread', () => {
  const a = link('alpha.example', { time: baseTime, record_count: 1 })
  const b = link('beta.example', { time: baseTime, record_count: 3 })
  const [story] = analyzeStories([a, b]).groups
  assert.equal(story.spanMinutes, 0)
  assert.equal(story.initialHosts, 2)
  assert.equal(story.hostsAddedAfterStart, 0)
  assert.equal(story.growthLabel, 'Same record time')
  assert.equal(story.recordsPerUrl, 2)
})

test('excludes repetitive cross-category single-host templates from groups while preserving all originals', () => {
  const templateTitle = 'Regional portal covering daily civic notices and public filings'
  const a1 = link('portal.example', { title: templateTitle, category: 'politics', path: '/a', record_count: 5 })
  const a2 = link('www.portal.example', { title: templateTitle, category: 'conflict', path: '/b', record_count: 4 })
  const b1 = link('other.example', { title: templateTitle, category: 'politics', path: '/c', record_count: 1 })
  const input = [a1, a2, b1]

  const result = analyzeStories(input)
  // portal.example is excluded as a cross-category template; other.example alone cannot form a 2-host group.
  assert.equal(result.groups.length, 0)
  assert.deepEqual(groupRelatedHeadlines(input), [])
  assert.equal(result.boilerplateUrlCount, 2)
  assert.deepEqual(result.boilerplateHosts, ['portal.example'])
  assert.equal(result.excludedTemplates.length, 1)
  assert.equal(result.excludedTemplates[0].reason, 'single_host_cross_category')
  assert.equal(result.excludedTemplates[0].urlCount, 2)
  assert.equal(result.excludedTemplates[0].recordCount, 9)
  assert.deepEqual(result.excludedTemplates[0].categories, ['conflict', 'politics'])
  assert.deepEqual(result.excludedTemplates[0].members, [a1, a2])

  // Originals are preserved in latestHeadlines and pool counts.
  assert.equal(latestHeadlines(input).length, 3)
  assert.equal(result.pool.urlCount, 3)
  assert.equal(result.pool.hostCount, 2)
  assert.equal(result.pool.recordCount, 10)
})

test('cross-category template exclusion only removes the offending host when two clean hosts still agree', () => {
  const t = 'Geneva negotiators finalize regional water-sharing accord after marathon talks'
  const spam1 = link('spam.example', { title: t, category: 'politics', path: '/1' })
  const spam2 = link('spam.example', { title: t, category: 'crisis', path: '/2' })
  const clean1 = link('one.example', { title: t, category: 'diplomacy', path: '/a' })
  const clean2 = link('two.example', { title: t, category: 'diplomacy', path: '/b' })

  const result = analyzeStories([spam1, spam2, clean1, clean2])
  assert.equal(result.groups.length, 1)
  assert.equal(result.groups[0].hostCount, 2)
  assert.deepEqual(result.groups[0].hosts, ['one.example', 'two.example'])
  assert.equal(result.boilerplateUrlCount, 2)
})

test('excludes repeated station or directory templates even if mirrored by another host', () => {
  const banner = 'Radio Station WHMI 93.5 FM — Livingston County Michigan News, Weather, Traffic, Sports, School Updates, and the Best Classic Hit'
  const w1 = link('www.whmi.com', { title: banner, path: '/story-1', time: '2026-12-03T06:00:00Z' })
  const w2 = link('www.whmi.com', { title: banner, path: '/story-2', time: '2026-12-03T06:00:00Z' })
  const mirror = link('mirror.example', { title: banner, path: '/story-1', time: '2026-12-03T06:10:00Z' })

  const result = analyzeStories([w1, w2, mirror])
  assert.equal(result.groups.length, 0)
  assert.equal(result.excludedTemplates.length, 1)
  assert.equal(result.excludedTemplates[0].host, 'whmi.com')
  assert.equal(result.excludedTemplates[0].reason, 'single_host_directory_template')
  assert.equal(result.boilerplateUrlCount, 2)
  assert.equal(result.pool.urlCount, 3)
  assert.equal(latestHeadlines([w1, w2, mirror]).length, 3)
})

test('tracks non-boilerplate single-host repeats separately without grouping them', () => {
  const r1 = link('solo.example', { title: other, path: '/1', record_count: 2 })
  const r2 = link('solo.example', { title: other, path: '/2', record_count: 3 })
  const result = analyzeStories([r1, r2])
  assert.equal(result.groups.length, 0)
  assert.equal(result.excludedTemplates.length, 0)
  assert.equal(result.singleHostRepeats.length, 1)
  assert.equal(result.singleHostRepeats[0].host, 'solo.example')
  assert.equal(result.singleHostRepeats[0].urlCount, 2)
  assert.equal(result.singleHostRepeats[0].recordCount, 5)
})

test('sampleDiversity computes exact host concentration, records/URL, and guards small or missing counts', () => {
  const small = [
    link('a.example', { path: '/1', record_count: 4 }),
    link('www.A.example', { path: '/2', record_count: 2 }),
    link('www.A.example', { url: ' https://www.A.example/2 ', record_count: 99 }), // duplicate trimmed URL ignored
    link('b.example', { path: '/1', record_count: 3 }),
  ]
  assert.deepEqual(sampleDiversity(small), {
    urlCount: 3,
    hostCount: 2,
    recordCount: 9,
    recordsPerUrl: 3,
    effectiveHosts: null,
  })

  // 20 unique URLs evenly split across 2 hosts => effectiveHosts = 2
  const twenty = Array.from({ length: 20 }, (_, i) =>
    link(i < 10 ? 'a.example' : 'b.example', { path: `/${i}`, record_count: 1 }),
  )
  assert.equal(sampleDiversity(twenty).effectiveHosts, 2)

  // Missing/invalid record counts produce null ratio instead of misleading 0
  const noCounts = [link('a.example', { record_count: undefined }), link('b.example', { record_count: NaN })]
  assert.equal(sampleDiversity(noCounts).recordsPerUrl, null)
})

test('analyzeStories never reads beyond the 240-link coverage pool', () => {
  const sample = [
    link('a.example'),
    ...Array(SAMPLE_LIMIT - 2).fill(link('empty.example', { title: null })),
    link('b.example'),
  ]
  Object.defineProperty(sample, SAMPLE_LIMIT, { get() { assert.fail('read beyond coverage pool') } })
  const result = analyzeStories(sample)
  assert.equal(result.groups.length, 1)
  assert.equal(result.groups[0].hostCount, 2)
})

test('replays independently labeled v1.3 follow-up pairs and measures holdout accuracy and boilerplate guard', () => {
  const file = new URL('../../docs/V1.3_RELATED_FOLLOWUP_PAIRS.json', import.meta.url)
  const { pairs } = JSON.parse(readFileSync(file, 'utf8'))

  const expected = {
    development: { tp: 7, fp: 0, tn: 27, fn: 10, uncertainMatched: 1, boilerplateIds: [] },
    holdout: { tp: 6, fp: 0, tn: 22, fn: 13, uncertainMatched: 1, boilerplateIds: ['0e9bb34a774a'] },
  }

  for (const split of ['development', 'holdout']) {
    const metrics = { tp: 0, fp: 0, tn: 0, fn: 0, uncertainMatched: 0, boilerplateIds: [] }
    for (const pair of pairs.filter(p => p.split === split && p.label !== 'excluded')) {
      const sample = pair.urls.map((url, i) => ({
        url,
        domain: new URL(url).hostname,
        title: pair.titles[i],
        latest_record_time: pair.slots[i].replace(/(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})/, '$1-$2-$3T$4:$5:$6Z'),
        record_count: 1,
        category: '',
        event_label: '',
        actor1_name: null,
        actor2_name: null,
        gdelt_id: null,
        event_code: null,
        country_name: 'Unknown',
        geographic_precision: 'unknown',
        location_name: null,
      }))
      const analysis = analyzeStories(sample)
      const grouped = analysis.groups.length > 0
      assert.equal(grouped, groupRelatedHeadlines(sample).length > 0, pair.id)
      if (analysis.excludedTemplates.length > 0) metrics.boilerplateIds.push(pair.id)
      if (pair.label === 'same') {
        if (grouped) metrics.tp++
        else metrics.fn++
      } else if (pair.label === 'different') {
        if (grouped) metrics.fp++
        else metrics.tn++
      } else if (grouped) {
        metrics.uncertainMatched++
      }
    }
    assert.deepEqual(metrics, expected[split], split)
  }
})
