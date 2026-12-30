import { ArrowDownRight, ArrowUpRight } from 'lucide-react'
import type { Filters, History } from './api'
import { categoryLabel, count, percentage, periodLink, utc } from './format'

export function Insight({ data, filters, week }: { data: History; filters: Filters; week: boolean }) {
  const period = week ? data.comparison_7d : data.comparison_24h
  const shares = period.country_shares
  const row = shares?.rows[0]
  if (!shares || !row || Math.abs(row.change_points) < 0.01 || (filters.category && period.category_rules_changed)
    || period.absolute_change === null || !shares.current_total || !shares.previous_total) return null
  const rising = row.change_points > 0
  const Arrow = rising ? ArrowUpRight : ArrowDownRight
  return <section className="insight" aria-label="Reporting insight">
    <Arrow size={27} aria-hidden="true" />
    <div>
      <h2>{row.country_name}’s share of worldwide records {rising ? 'rose' : 'fell'} from{' '}
        {percentage(row.previous, shares.previous_total)} to {percentage(row.current, shares.current_total)}.</h2>
      <p>{week ? '7 days' : '24 hours'} ending {utc(period.current.end)} vs. the preceding period ·{' '}
        {filters.category ? categoryLabel(filters.category) : 'All categories'} ·{' '}
        {count(row.previous)} → {count(row.current)} records ·{' '}
        <a href={periodLink(period.current, filters, 'share-title')}>Compare shares</a></p>
    </div>
    {row.current_retained > 0 &&
      <a className="outline-button" href={periodLink(period.current, { ...filters, country: row.country_code })}>
        Read coverage{row.current_retained < row.current && ' (' + count(row.current_retained) + ' retained)'}</a>}
  </section>
}
