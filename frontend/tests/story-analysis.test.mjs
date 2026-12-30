import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { groupRelatedHeadlines, latestHeadlines } from '../src/storyAnalysis.ts'

const title = 'Lisbon council approves new river crossing after lengthy debate'
const other = 'Osaka engineers reopen railway bridge after winter repairs'
const noon = '2026-12-01T12:00:00Z'

function link(domain, headline = title, time = noon, path = '/article') {
  return Object.freeze({
    url: `https://${domain}${path}`, domain, title: headline, latest_record_time: time,
    record_count: 1, category: 'politics', event_label: 'Statement', event_code: '010',
    actor1_name: null, actor2_name: null, gdelt_id: null, country_name: 'Unknown',
    geographic_precision: 'unknown', location_name: null,
  })
}

test('Latest takes one link per host per round only within exact record-time ties', () => {
  const a = link('a.org')
  const a2 = link('www.A.org', title, '2026-12-01T13:00:00+01:00', '/second')
  const a3 = link('a.org', title, noon, '/third')
  const b = link('b.org')
  const b2 = link('b.org', title, noon, '/second')
  const c = link('local.a.org')
  const newer = link('a.org', title, '2026-12-01T12:00:00.000001Z', '/new')
  const older = link('d.org', title, '2026-12-01T11:59:59Z')
  const input = Object.freeze([newer, a, a2, a3, b, b2, c, older])
  const result = latestHeadlines(input)
  assert.deepEqual(result, [newer, a, b, c, a2, b2, a3, older])
  assert.ok(result.every(item => input.includes(item)))
  assert.deepEqual(latestHeadlines([]), [])
})

test('returns original links in time order, with the range of their latest records in UTC', () => {
  const first = link('citypress.example', 'City Press | ' + title, '2026-12-01T12:30:00+01:00')
  const last = link('wire.example', 'UPDATE: ' + title.toUpperCase() + '!')
  const middle = link('wire.example', title + ' – Wire', '2026-12-01T11:45:00.000000Z', '/b')
  const input = Object.freeze([first, last, middle])
  const result = groupRelatedHeadlines(input)
  assert.deepEqual(result, [{
    members: [last, middle, first], hostCount: 2,
    earliestRecordTime: '2026-12-01T11:30:00.000Z', latestRecordTime: '2026-12-01T12:00:00.000Z',
  }])
  assert.equal(result[0].members[0], last)
  assert.deepEqual(groupRelatedHeadlines([...input].reverse()), result)
})

test('changed subject, direction, number, negation and development defeat high overlap', () => {
  const cases = [
    ['Mahendra vs State of Rajasthan on 28 November 2026', 'Maniram vs State of Rajasthan on 28 November 2026'],
    ['Madrid defeats Lisbon in European youth football final', 'Lisbon defeats Madrid in European youth football final'],
    ['Bank forecasts annual economic growth of 2.5%', 'Bank forecasts annual economic growth of 25%'],
    [title, title.replace('approves', 'rejects')],
    [title, title.replace('approves', 'does not approve')],
    [title, title + '?'],
    [title, title.replace('Lisbon', 'Porto')],
    [title, other],
  ]
  for (const [a, b] of cases) {
    assert.deepEqual(groupRelatedHeadlines([link('a.example', a), link('b.example', b)]), [], b)
  }
})

test('numeric comparisons, spaced signs and ratios survive headline cleanup', () => {
  const forecast = 'Regional bank predicts annual growth of '
  for (const [a, b] of [['<5%', '>5%'], ['≤ 5%', '≥ 5%'], ['- 5%', '5%'], ['− 5%', '+ 5%'],
    ['4/5', '4:5'], ['4 / 5', '4 : 5'], ['>USD 5', '<USD 5']]) {
    assert.deepEqual(groupRelatedHeadlines([
      link('a.example', forecast + a), link('b.example', forecast + b),
    ]), [], a + ' and ' + b)
  }
  assert.equal(groupRelatedHeadlines([
    link('a.example', forecast + '< 5%'), link('b.example', forecast + '<5%'),
  ]).length, 1)
})

test('no grouping by shared coded fields, missing titles, repetitive or generic site text', () => {
  for (const headline of [null, '', '   ', 'Storm warning', 'Breaking news breaking news breaking news',
    'Latest news, weather, sports, business and politics from around the world today']) {
    assert.deepEqual(groupRelatedHeadlines([link('a.example', headline), link('b.example', headline)]), [])
  }
  assert.deepEqual(groupRelatedHeadlines([]), [])
})

test('one host including www cannot create a group, duplicates contribute one trimmed URL', () => {
  const a = link('a.example')
  const www = link('WWW.A.example')
  const b = link('b.example')
  assert.deepEqual(groupRelatedHeadlines([a, www, a, { ...a, domain: 'b.example' }]), [])
  const older = { ...a, url: ' ' + a.url + ' ', latest_record_time: '2026-12-01T11:45:00Z' }
  const query = link('b.example', title, noon, '/article?edition=2')
  const [group] = groupRelatedHeadlines([older, a, a, b, query, b])
  assert.equal(group.hostCount, 2)
  assert.deepEqual(group.members, [a, b, query])
})

test('preserves accents and script, handles composed forms, makes no translation guesses', () => {
  const spanish = 'México inaugura nueva estación ferroviaria en Mérida'
  const chinese = '上海今天正式开通全新跨江铁路客运专线'
  for (const headline of [spanish, chinese, 'الحكومة تعلن افتتاح جسر جديد في القاهرة']) {
    const a = link('a.example', headline)
    const b = { ...link('b.example', headline.normalize('NFD')), language: 'en' }
    assert.equal(groupRelatedHeadlines([a, b])[0].hostCount, 2)
  }
  assert.deepEqual(groupRelatedHeadlines([
    link('a.example', spanish), link('b.example', spanish.replace('México', 'Mexico')),
    link('c.example', 'Mexico opens new railway station in Mérida'),
    link('d.example', chinese), link('e.example', chinese.replace('上海', '北京')),
  ]), [])
})

test('invalid or local times and out-of-window articles cannot enter the range', () => {
  for (const time of ['', 'yesterday', '2026-12-01', '2026-12-01T12:00:00', '2026-12-01T24:00:00Z',
    '2026-12-01T12:60:00Z', '2026-12-01T11:29:59.999Z', '2026-12-01T12:30:00.001Z']) {
    assert.deepEqual(groupRelatedHeadlines([link('a.example'), link('b.example', title, time)]), [], time)
  }
  assert.deepEqual(groupRelatedHeadlines([
    link('a.example', title, '2026-03-01T12:00:00Z'), link('b.example', title, '2026-02-29T12:00:00Z'),
  ]), [])
})

test('no time chaining, overlapping membership or suppression by newer single-host copies', () => {
  const a = link('a.example')
  const b = link('b.example', title, '2026-12-01T11:40:00Z')
  const c = link('c.example', title, '2026-12-01T11:20:00Z')
  const d = link('d.example', title, '2026-12-01T11:00:00Z')
  assert.deepEqual(groupRelatedHeadlines([d, b, c, a]).map(g => g.members), [[a, b], [c, d]])
  const copy = link('a.example', title, b.latest_record_time, '/copy')
  assert.deepEqual(groupRelatedHeadlines([a, copy, c]).map(g => g.members), [[copy, c]])
})

test('host count ranks ahead of recency, independent of repeated links, records and event metadata', () => {
  const flood = Array.from({ length: 12 }, (_, i) => ({
    ...link('a.example', title, noon, '/' + i), record_count: 20_000, actor1_name: 'Lisbon',
  }))
  const diverse = ['f', 'g', 'h'].map(name => link(name + '.example', other, '2026-12-01T11:00:00Z'))
  const sample = [...flood, link('b.example'), ...diverse]
  const groups = groupRelatedHeadlines(sample)
  assert.deepEqual(groups.map(g => g.hostCount), [3, 2])
  assert.deepEqual(groups[0].members, diverse)
  assert.deepEqual(groupRelatedHeadlines(sample.reverse()), groups)
})

test('equal host counts favor recent records then URL, even with reversed input', () => {
  const earlier = '2026-12-01T10:00:00Z'
  const sample = [
    link('a.example', title, earlier), link('b.example', title, earlier),
    link('c.example', title), link('d.example', title),
    link('e.example', other), link('f.example', other),
  ]
  const groups = groupRelatedHeadlines(sample.reverse())
  assert.deepEqual(groups.map(g => g.members[0].domain), ['c.example', 'e.example', 'a.example'])
})

test('only the supplied first 240 slots are inspected, even when most lack titles', () => {
  const sample = [link('a.example'), ...Array(238).fill(link('empty.example', null)), link('b.example')]
  Object.defineProperty(sample, 240, { get() { assert.fail('read beyond coverage pool') } })
  assert.equal(groupRelatedHeadlines(sample)[0].hostCount, 2)
  sample[239] = link('b.example', title + 'x'.repeat(500))
  assert.deepEqual(groupRelatedHeadlines(sample), [])
})

test('replay public v1.3 follow-up pairs, using export slots as record-time proxies', () => {
  const file = new URL('../../docs/V1.3_RELATED_FOLLOWUP_PAIRS.json', import.meta.url)
  const { pairs } = JSON.parse(readFileSync(file, 'utf8'))
  for (const split of ['development', 'holdout']) {
    const selected = { same: 0, different: 0, uncertain: 0 }
    for (const pair of pairs.filter(p => p.split === split && p.label !== 'excluded')) {
      const sample = pair.urls.map((url, i) => ({
        url, domain: new URL(url).hostname, title: pair.titles[i],
        latest_record_time: pair.slots[i].replace(/(....)(..)(..)(..)(..)(..)/, '$1-$2-$3T$4:$5:$6Z'),
      }))
      if (groupRelatedHeadlines(sample).length) selected[pair.label]++
    }
    // Regression counts on previously reviewed pairs, including unresolved titles.
    assert.deepEqual(selected, { same: split === 'development' ? 7 : 6, different: 0, uncertain: 1 }, split)
  }
})

test('does not silently drop subdomains or confuse a score with signed numbers', () => {
  assert.deepEqual(groupRelatedHeadlines([
    link('city.example.org', 'City - ' + title), link('a.org'),
  ]), [])
  assert.deepEqual(groupRelatedHeadlines([
    link('a.org', title + ' 5-0'), link('b.org', title + ' 5 -0'),
  ]), [])
})
