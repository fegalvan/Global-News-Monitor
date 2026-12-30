import { CartesianGrid, ComposedChart, Line, Bar, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import type { Filters, History } from './api'
import { count, periodLink } from './format'

export default function HistoryChart({ daily, filters, boundary }: {
  daily: History['daily']; filters: Filters; boundary: string | null
}) {
  const data = daily.map((day) => ({ ...day, date: new Date(day.start).toISOString().slice(5, 10) }))
  const hasDays = daily.some((day) => day.count !== null)
  return (
    <figure className="history-chart">
      <figcaption>{hasDays
        ? 'Daily reporting · Bars show complete UTC days (a flat baseline tick marks a complete zero). The line shows the seven-day average. Gaps mark missing updates or older category rules.'
        : 'No complete, comparable UTC days to plot. Check daily updates below.'}</figcaption>
      {hasDays && <div>
        <ResponsiveContainer width="100%" height={175}>
          <ComposedChart data={data} margin={{ top: 8, right: 10, bottom: 4, left: 4 }}>
            <CartesianGrid stroke="#1f2d3c" vertical={false} />
            <XAxis dataKey="date" minTickGap={22} axisLine={false} tickLine={false} tick={{ fill: '#8298ae', fontSize: 11, fontFamily: 'ui-monospace, Consolas, monospace' }} />
            <YAxis width={53} axisLine={false} tickLine={false} tick={{ fill: '#8298ae', fontSize: 11, fontFamily: 'ui-monospace, Consolas, monospace' }} allowDecimals={false} tickFormatter={count} />
            <Tooltip cursor={{ fill: 'rgba(72, 192, 216, 0.08)' }} contentStyle={{ background: '#0d1620', border: '1px solid #354a60', borderRadius: 2 }}
              labelStyle={{ color: '#e6edf4' }} formatter={(value) => count(Number(value))} />
            <Bar dataKey="count" name="Event records" fill="#3da7c2" minPointSize={(value) => (value === 0 ? 2 : 0)} isAnimationActive={false} />
            <Line dataKey="rolling_average" name="Seven-day average" stroke="#e5a94c"
              strokeWidth={2} dot={false} connectNulls={false} isAnimationActive={false} />
          </ComposedChart>
        </ResponsiveContainer>
      </div>}
      <details>
        <summary>Daily counts and source updates</summary>
        <p>Open a linked date to compare it with the previous day. The last column opens retained coverage, even on days with gaps.</p>
        <table>
          <thead><tr><th scope="col">UTC day</th><th scope="col">Updates</th><th scope="col">Records</th><th scope="col">Retained</th></tr></thead>
          <tbody>{[...daily].reverse().map((day) => {
            const date = new Date(day.start).toISOString().slice(0, 10)
            const oldRules = filters.category && boundary && Date.parse(day.start) < Date.parse(boundary)
            return <tr key={date}>
              <th scope="row">{day.count === null ? date : <a href={periodLink(day, filters, 'indicators')}>{date}</a>}</th>
              <td>{day.completed}/{day.expected}</td>
              <td>{day.count === null ? (oldRules ? 'Old rules' : 'Gap') : count(day.count)}</td>
              <td>{day.retained > 0 && !oldRules
                ? <a aria-label={`Coverage for ${date}, ${day.retained} retained records`} href={periodLink(day, filters)}>{count(day.retained)}</a>
                : day.count === null ? '—' : '0'}</td>
            </tr>
          })}</tbody>
        </table>
      </details>
    </figure>
  )
}
