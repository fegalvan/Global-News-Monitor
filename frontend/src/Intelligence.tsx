import type { Analytics, Comparison, CountryProfile, Filters, History, Period } from './api'
import { queryParams } from './api'
import { categoryLabel, count, coverageTotals, latestComparableDay, periodLink, utc } from './format'
import { PanelHeading } from './Panels'
import { useResource } from './useDashboard'
import { lazy, Suspense, useState } from 'react'

const HistoryChart = lazy(() => import('./HistoryChart'))

const anomalyLabels: Record<History['anomaly']['status'], string> = {
  incomplete_observation: 'Some source updates are missing from this 24-hour period',
  insufficient_history: 'More comparable weeks are needed',
  low_baseline_volume: 'Too few typical records to flag an increase reliably',
  elevated: 'Unusually high reporting activity',
  within_threshold: 'No unusual increase flagged',
  category_rules_changed: 'This period uses older category rules',
}

function signed(value: number, digits = 0) {
  return new Intl.NumberFormat(undefined, { signDisplay: 'exceptZero', maximumFractionDigits: digits }).format(value)
}

function Change({ title, comparison, filters, boundary }: {
  title: string; comparison: Comparison; filters: Filters; boundary: string | null
}) {
  const { current, previous, absolute_change, percent_change } = comparison
  const comparable = (period: Period) => !filters.category || !boundary || Date.parse(period.start) >= Date.parse(boundary)
  const observed = (period: Period) => {
    if (!comparable(period)) return 'older rules'
    if (!period.completed && !period.observed) return 'no data'
    return count(period.observed) + (period.completed === period.expected ? '' : ' available')
  }
  const shifts = comparison.category_changes?.filter((row) => row.change !== 0) ?? []
  const incomplete = current.completed !== current.expected || previous.completed !== previous.expected
  return (
    <div className="history-change">
      <h3>{title}</h3>
      {absolute_change === null
        ? <strong>{incomplete ? 'Incomplete coverage' : 'Category rules differ'}</strong>
        : <strong>{signed(absolute_change)} records{percent_change === null ? '' : ` · ${signed(percent_change, 1)}%`}</strong>}
      <p>Previous {observed(previous)} · Current {observed(current)}</p>
      {incomplete && <small>Source updates {previous.completed}/{previous.expected} previous · {current.completed}/{current.expected} current</small>}
      {comparison.category_rules_changed && <small>Category comparisons are unavailable across a change in the coding rules.</small>}
      {absolute_change !== null && percent_change === null && <small>Percent change needs at least 20 previous records.</small>}
      {shifts.length > 0 && <details>
        <summary>Changes by category</summary>
        <ul className="trend-shifts">{shifts.map((row) => {
          const period = row.change > 0 ? current : previous
          return <li key={row.category}>
            <span>{categoryLabel(row.category)} · {count(row.previous)} → {count(row.current)}</span>
            {period.retained === period.observed
              ? <a href={periodLink(period, { ...filters, category: row.category })}
                aria-label={`${signed(row.change)} records. See ${categoryLabel(row.category)} coverage in the ${row.change > 0 ? 'current' : 'previous'} period`}>{signed(row.change)}</a>
              : <span>{signed(row.change)}</span>}
          </li>
        })}</ul>
        {shifts.some((row) => {
          const period = row.change > 0 ? current : previous
          return period.retained === period.observed
        }) && <small>Linked changes open the period with more records.</small>}
      </details>}
      <div className="trend-links">
        {[previous, current].map((period) => {
          if (!period.observed || !comparable(period)) return null
          const label = period === previous ? 'Previous' : 'Current'
          return period.retained
            ? <a key={label} href={periodLink(period, filters)}>{label} coverage
              {period.retained < period.observed && ` (${count(period.retained)} retained)`}</a>
            : <small key={label}>{label} counts only</small>
        })}
      </div>
    </div>
  )
}

function CountryShares({ data, filters }: { data: History; filters: Filters }) {
  const [week, setWeek] = useState(false)
  const daily = data.comparison_24h.country_shares
  const weekly = data.comparison_7d.country_shares
  const useWeek = Boolean(weekly && (week || !daily))
  const comparison = useWeek ? data.comparison_7d : data.comparison_24h
  const shares = comparison.country_shares
  if (!shares) return null
  const { previous_total, current_total, rows } = shares
  const max = Math.max(...rows.map((row) => Math.abs(row.change_points))) || 1
  return (
    <section className="country-shares" aria-labelledby="share-title">
      <div className="share-heading">
        <h3 id="share-title">Share of worldwide records</h3>
        {daily && weekly ? <div role="group" aria-label="Period for country shares">
          <button type="button" aria-pressed={!useWeek} onClick={() => setWeek(false)}>24 hours</button>
          <button type="button" aria-pressed={useWeek} onClick={() => setWeek(true)}>7 days</button>
        </div> : <span>{useWeek ? '7 days' : '24 hours'}</span>}
      </div>
      <p>{filters.country ? 'Country share' : 'Largest shifts'} in {filters.category ? categoryLabel(filters.category) : 'all categories'}.
        {' '}Worldwide totals went from {count(previous_total)} to {count(current_total)} records, including unknown locations (not listed as a row).</p>
      {rows.length > 0 && <>
        <table>
          <thead><tr><th scope="col">Country</th><th scope="col">Previous</th><th scope="col">Current</th>
            <th scope="col">Change <span className="sr-only">in percentage points</span></th></tr></thead>
          <tbody>{rows.map((row) => {
            const points = row.change_points
            return <tr key={row.country_code}>
              <th scope="row">{row.country_name}</th>
              {(['previous', 'current'] as const).map((key) => {
                const total = key === 'previous' ? previous_total : current_total
                const retained = row[`${key}_retained`]
                const share = 100 * row[key] / total
                return <td key={key}>
                  <strong>{share > 0 && share < .01 ? '<0.01' : share.toFixed(2)}%</strong>
                  {retained ? <a href={periodLink(comparison[key], { ...filters, country: row.country_code })}
                    aria-label={`Open ${key} ${row.country_name} coverage, ${count(retained)} of ${count(row[key])} records retained`}>
                    {count(row[key])}{retained < row[key] && '*'}</a> : <span>{count(row[key])}</span>}
                </td>
              })}
              <td>
                {rows.length > 1 && <span className="share-track" aria-hidden="true"><i style={{
                  left: points < 0 ? `${50 + 50 * points / max}%` : '50%',
                  width: `${50 * Math.abs(points) / max}%`, background: points < 0 ? '#e8bc83' : 'var(--accent)',
                }} /></span>}
                {points && Math.abs(points) < .01 ? (points > 0 ? '+<0.01' : '−<0.01') : signed(points, 2)}
              </td>
            </tr>
          })}</tbody>
        </table>
        <p>Change is in percentage points. A rise from 4% to 5% adds one point.</p>
        {rows.some((row) => row.current_retained || row.previous_retained) && <p>Underlined counts open coverage.
          {rows.some((row) => (row.current_retained && row.current_retained < row.current)
            || (row.previous_retained && row.previous_retained < row.previous)) && ' * Only some records are still available.'}</p>}
      </>}
      <p>{!rows.length && 'No eligible comparison. '}Each worldwide total must reach 20 records. A country needs 20 in at least one period.</p>
    </section>
  )
}

export function HistoricalAnalysis({ filters, refresh, unavailable, placeName }: {
  filters: Filters | null; refresh: number; unavailable: boolean; placeName: string
}) {
  const query = useResource<History>(filters ? `/history?${queryParams(filters)}` : null, refresh)
  const data = query.data
  const latest = data && data.comparison_24h.absolute_change === null && latestComparableDay(data.daily)
  return (
    <section className="panel history-panel" id="indicators" tabIndex={-1}>
      <PanelHeading title="Reporting trends" subtitle={`${placeName} · ${filters?.category ? categoryLabel(filters.category) : 'All categories'}`} />
      {data && filters ? (
        <div className="history-content">
          <p className="history-time">Comparisons end at {utc(data.comparison_24h.current.end)}. Trends rounds down to the hour.</p>
          {latest && <p className="history-time"><a href={periodLink(latest, filters, 'indicators')}>
            Compare the latest complete pair of days in the chart</a> · through {utc(latest.start).slice(0, 11)}</p>}
          {filters?.category && data.category_history_from && data.daily.some((day) => Date.parse(day.start) < Date.parse(data.category_history_from!))
            && <p className="history-time">The category chart starts with reclassified history on {utc(data.category_history_from)}.</p>}
          <div className="history-comparisons">
            <Change title="24 hours vs. prior 24 hours" comparison={data.comparison_24h} filters={filters} boundary={data.category_history_from} />
            <Change title="7 days vs. prior 7 days" comparison={data.comparison_7d} filters={filters} boundary={data.category_history_from} />
          </div>
          {[data.comparison_24h, data.comparison_7d].some(({ current, previous }) =>
            current.retained < current.observed || previous.retained < previous.observed) &&
            <p className="history-time">Some record details have expired. Trends keeps hourly counts for 90 days. Links use only retained records.</p>}
          <CountryShares data={data} filters={filters} />
          <div className="anomaly-card">
            <h3>Unusual increases</h3>
            <strong className={data.anomaly.status === 'elevated' ? 'elevated-activity' : undefined}>
              {anomalyLabels[data.anomaly.status]}
            </strong>
            <p>Comparable 24-hour periods from prior weeks · {data.anomaly.baseline_samples} available · {data.anomaly.minimum_samples} needed
              {data.anomaly.expected === null ? '' : ` · Typical count ${count(data.anomaly.expected)}`}
              {data.anomaly.observed === null ? '' : ` · Current count ${count(data.anomaly.observed)}`}
            </p>
            {data.anomaly.status === 'elevated' && data.comparison_24h.current.retained > 0 &&
              <a href={periodLink(data.comparison_24h.current, filters)}>Explore links from this increase</a>}
            <details>
              <summary>How this indicator works</summary>
              <p>The baseline uses up to 12 complete 24-hour periods, ending on the same UTC weekday and hour.
                A flag requires a score of at least 3.5, at least 20 more records, and at least 50% more activity
                than the baseline median of 20 or more. Scores are descriptive. Source gaps, uneven reporting,
                and correlated stories can affect them.</p>
              {data.anomaly.score !== null && <p>Score {data.anomaly.score.toFixed(2)} · Baseline scale {data.anomaly.robust_scale?.toFixed(1)}</p>}
            </details>
          </div>
          <Suspense fallback={<p className="panel-empty">Loading historical chart…</p>}>
            <HistoryChart daily={data.daily} filters={filters} boundary={data.category_history_from} />
          </Suspense>
        </div>
      ) : <p className="panel-empty" role={query.error || unavailable ? 'alert' : 'status'}>{query.error || unavailable
        ? 'Reporting history is unavailable. Refresh to retry.' : 'Loading reporting history…'}</p>}
    </section>
  )
}

export function CountryOverview({ filters, analytics, name, refresh, unavailable }: {
  filters: Filters | null; analytics?: Analytics; name: string; refresh: number; unavailable: boolean
}) {
  const query = useResource<CountryProfile>(filters?.country
    ? `/country-profile?${queryParams(filters, { include_sources: 'false' })}` : null, refresh)
  const coverage = analytics && coverageTotals(analytics.coverage)
  return (
    <section className="panel country-profile" id="country-profile" tabIndex={-1}>
      <PanelHeading title={name} subtitle="Country profile based on the reported location of each event">
        <a href="#coverage" className="outline-button">Explore news coverage</a>
      </PanelHeading>
      <div className="profile-content profile-lists">
        {analytics && <div>
          <div className="profile-summary">
            <span><strong>{count(analytics.summary.total_events)}</strong> retained records</span>
          </div>
          <p className="profile-coverage">{count(analytics.summary.geolocated_events)} records with coordinates
            {' · '}{coverage?.completed ?? 0}/{coverage?.expected ?? 0} expected updates with complete detail (typically kept 17 days).
            {' '}A map point can represent a country, region, or locality.</p>
        </div>}
        <div>
          <h3>Most reported locations</h3>
          {query.data ? query.data.locations.length ? <ol>{query.data.locations.map((row) => <li key={row.label}>
            <span>{row.label}</span><strong>{count(row.count)}</strong>
          </li>)}</ol> : <p>No location detail in this selection.</p>
            : <p role={query.error || unavailable ? 'alert' : 'status'}>{query.error || unavailable
              ? 'Country details are unavailable. Refresh to retry.' : 'Loading country details…'}</p>}
        </div>
      </div>
    </section>
  )
}
