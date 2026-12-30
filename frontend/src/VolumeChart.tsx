import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import type { Analytics, Bucket, Window } from './api'
import { activitySeries, count, utc } from './format'
import { PanelHeading } from './Panels'

const hourLabel = new Intl.DateTimeFormat('en-GB', { hour: '2-digit', minute: '2-digit', timeZone: 'UTC' })
const dateLabel = new Intl.DateTimeFormat('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' })

export default function VolumeChart({ analytics, window, bucket, loading }: {
  analytics?: Analytics; window: Window; bucket: Bucket; loading: boolean
}) {
  const coverage = analytics?.coverage ?? []
  const parsedCheckedAt = analytics?.checked_at_utc ? Date.parse(analytics.checked_at_utc) : NaN
  const checkedAt = Number.isFinite(parsedCheckedAt) ? parsedCheckedAt : undefined
  const rows = activitySeries(analytics?.series ?? [], window, bucket, coverage, checkedAt)
  return (
    <section className="panel volume-panel">
      <PanelHeading title="Activity Timeline" tag="Complete intervals only" subtitle={`Event records per complete ${bucket} · UTC`} />
      {rows.some((row) => row.count !== null) ? (
        <div className="volume-chart" role="region" aria-label={`Chart of event records per ${bucket}`}>
          <ResponsiveContainer width="100%" height="100%" minWidth={0}>
            <AreaChart data={rows} margin={{ left: 0, right: 14, top: 8, bottom: 0 }}>
              <CartesianGrid vertical={false} stroke="#1f2d3c" strokeDasharray="3 4" />
              <XAxis dataKey="time" tickFormatter={(time) => (bucket === 'hour' ? hourLabel : dateLabel).format(time)}
                minTickGap={24} tickLine={false} axisLine={false} tick={{ fill: '#8298ae', fontSize: 11, fontFamily: 'ui-monospace, Consolas, monospace' }} />
              <YAxis width={46} allowDecimals={false} tickCount={4} tickFormatter={count}
                axisLine={false} tickLine={false} tick={{ fill: '#8298ae', fontSize: 11, fontFamily: 'ui-monospace, Consolas, monospace' }} />
              <Tooltip cursor={{ stroke: 'rgba(72, 192, 216, 0.35)', strokeWidth: 1 }} labelFormatter={(time) => utc(new Date(Number(time)).toISOString())}
                formatter={(value) => [count(Number(value)), 'Event records']}
                contentStyle={{ background: '#0d1620', color: '#e6edf4', border: '1px solid #354a60', borderRadius: 2 }} />
              <Area type="linear" dataKey="count" stroke="#48c0d8" strokeWidth={2}
                fill="#48c0d8" fillOpacity={0.14} isAnimationActive={false}
                dot={{ r: 2.2, fill: '#48c0d8', strokeWidth: 0 }} />
            </AreaChart>
          </ResponsiveContainer>
        </div>
      ) : <p className="panel-empty">{loading ? 'Loading reporting activity…' : analytics ? `No complete ${bucket === 'hour' ? 'hours' : 'days'} in this selection.` : 'Reporting activity unavailable.'}</p>}
      {analytics && rows.some((row) => row.count === null) && <p className="coverage-note">
        Gaps mark missing updates, partial {bucket === 'hour' ? 'hours' : 'days'} at the edges, or intervals not yet finished in UTC.
      </p>}
    </section>
  )
}
