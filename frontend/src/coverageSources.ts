import type { SourceCoverage } from './api'

function share(part: number, total: number) {
  if (!total) return '—'
  const percent = 100 * part / total
  return percent > 0 && percent < 0.1 ? '<0.1%' : `${percent.toFixed(1)}%`
}

// The API ranks up to eight hosts before headline search or domain selection.
export function sourceBreakdown({ domains, unique_urls, linked_records }:
  Pick<SourceCoverage, 'domains' | 'unique_urls' | 'linked_records'>) {
  const articles = unique_urls - domains.reduce((sum, row) => sum + row.articles, 0)
  const records = linked_records - domains.reduce((sum, row) => sum + row.records, 0)
  const rows = articles > 0 ? [...domains, { domain: null, articles, records }] : domains
  return rows.map((row) => ({
    ...row, urlShare: share(row.articles, unique_urls), recordShare: share(row.records, linked_records),
  }))
}
