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
  const rows = activitySeries(analytics?.series ?? [], window, bucket, coverage)
  return (
    <section className="panel volume-panel">
      <PanelHeading title="Reporting over time" subtitle={`Event records per complete ${bucket} · UTC`} />
      {rows.some((row) => row.count !== null) ? (
        <div className="volume-chart" role="region" aria-label={`Chart of event records per ${bucket}`}>
          <ResponsiveContainer width="100%" height="100%" minWidth={0}>
            <AreaChart data={rows} margin={{ left: 0, right: 14, top: 8, bottom: 0 }}>
              <CartesianGrid vertical={false} stroke="#ccd2c7" strokeDasharray="3 4" />
              <XAxis dataKey="time" tickFormatter={(time) => (bucket === 'hour' ? hourLabel : dateLabel).format(time)}
                minTickGap={24} tickLine={false} axisLine={false} tick={{ fill: '#4a615e', fontSize: 11 }} />
              <YAxis width={44} allowDecimals={false} tickCount={4} tickFormatter={count}
                axisLine={false} tickLine={false} tick={{ fill: '#4a615e', fontSize: 11 }} />
              <Tooltip labelFormatter={(time) => utc(new Date(Number(time)).toISOString())}
                formatter={(value) => [count(Number(value)), 'Event records']}
                contentStyle={{ background: '#fffef9', color: '#192f30', border: '1px solid #405061', borderRadius: 4 }}
                itemStyle={{ color: '#075b50' }} />
              <Area type="linear" dataKey="count" stroke="#075b50" strokeWidth={2}
                fill="#075b50" fillOpacity={0.17} isAnimationActive={false}
                dot={{ r: 2.5, fill: '#075b50', strokeWidth: 0 }} />
            </AreaChart>
          </ResponsiveContainer>
        </div>
      ) : <p className="panel-empty">{loading ? 'Loading reporting activity…' : analytics ? `No complete ${bucket === 'hour' ? 'hours' : 'days'} in this selection.` : 'Reporting activity unavailable.'}</p>}
      {analytics && rows.some((row) => row.count === null) && <p className="coverage-note">
        Gaps mark missing updates or partial {bucket === 'hour' ? 'hours' : 'days'} at the edges of the window.
      </p>}
    </section>
  )
}
