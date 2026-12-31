export type Window = { start: string; end: string }
export type Filters = Window & { country?: string; category?: string }
export type Bucket = 'hour' | 'day'
export type Sample = { bucket_start: string; count: number }
export type Coverage = { bucket_start: string; expected_exports: number; completed_exports: number; expired_exports?: number }
export type Country = { country_code: string | null; country_name: string; count: number }
export type Cell = { latitude: number; longitude: number; count: number }
export type MapData = {
  cell_degrees: number; cells: (Cell & { grid_south: number; grid_west: number })[]
  viewport_events: number; omitted_events: number
}
export type CellDetail = {
  filters: Filters
  grid_south: number; grid_west: number; cell_degrees: number
  count: number
  category_counts: { primary_category: string; count: number }[]
  limit: number
  rows: (Event & { title?: string | null; title_source?: 'gdelt_gkg' | null })[]
}
export type WeatherStation = {
  icao: string; city: string; airport: string
  temperature_c: number | null; observed_at: string | null
}
export type WeatherFeed = {
  checked_at: string; stale: boolean; source_url: string
  items: WeatherStation[]
}
export type EarthquakeItem = {
  id: string; title: string; magnitude: number | null; place: string
  time_utc: string | null; updated_utc: string | null; status: string | null
  latitude: number; longitude: number; depth_km: number | null; url: string
}
export type EarthquakeFeed = {
  checked_at: string; stale: boolean; source_url: string
  items: EarthquakeItem[]
}
export type EarthImageMeta = {
  checked_at: string; stale: boolean; image_id: string; captured_at: string
  caption: string; credit: string; source_url: string; image_url: string
}

export type Analytics = {
  checked_at_utc?: string
  summary: { total_events: number; geolocated_events: number; countries_with_events: number }
  series: Sample[]
  coverage: Coverage[]
  country_counts: Country[]
  country_counts_truncated: boolean
  category_counts: { primary_category: string; count: number }[]
  map: { cell_degrees: number; cells: Cell[]; omitted_events: number } | null
}

export type Event = {
  event_id: number
  event_time_utc: string
  event_date: string | null
  event_label: string
  original_event_code: string | null
  event_code: string | null
  actor1_name: string | null
  actor2_name: string | null
  actor1_country_name: string | null
  actor2_country_name: string | null
  country_code: string | null
  country_name: string
  location_name: string | null
  original_country_code: string | null
  geographic_precision: 'none' | 'country' | 'administrative_area' | 'locality' | 'unknown'
  country_status: 'mapped' | 'missing' | 'unmapped'
  primary_category: string
  source_url: string | null
}

export type Cursor = { before_time: string; before_id: number }
export type EventPage = { rows: Event[]; next_cursor: Cursor | null }
export type SourceCoverage = {
  distinct_hosts: number; records_per_url: number | null
  inspected_records: number; linked_records: number; unique_urls: number
  search_matches?: number | null
  source_urls?: number
  titled_urls?: number
  has_more?: boolean
  earliest_inspected: string | null; truncated: boolean
  domains: { domain: string; articles: number; records: number }[]
  articles: {
    url: string; domain: string; record_count: number; latest_record_time: string
    category: string; event_label: string
    actor1_name: string | null; actor2_name: string | null; gdelt_id: string | null; event_code: string | null
    country_code?: string | null; country_name: string; location_name: string | null; geographic_precision: Event['geographic_precision']
    gkg_tone?: number | null; gkg_themes?: string[] | null; gkg_slot?: string | null
    title?: string | null; language?: string | null; title_source?: 'gdelt_gkg' | null
  }[]
}
export type Period = Window & { completed: number; expected: number; observed: number; retained: number }
export type Comparison = {
  current: Period; previous: Period
  absolute_change: number | null; percent_change: number | null
  category_rules_changed?: boolean
  category_changes?: { category: string; current: number; previous: number; change: number }[]
  country_shares?: {
    previous_total: number; current_total: number
    rows: {
      country_code: string; country_name: string; previous: number; current: number
      previous_retained: number; current_retained: number; change_points: number
    }[]
  }
}
export type History = {
  short_windows?: { hours: 3 | 6; comparison: Comparison; anomaly: History['anomaly'] }[]
  comparison_24h: Comparison
  comparison_7d: Comparison
  daily: (Period & { count: number | null; rolling_average: number | null })[]
  category_history_from: string | null
  anomaly: {
    status: 'incomplete_observation' | 'insufficient_history' | 'low_baseline_volume' | 'elevated' | 'within_threshold' | 'category_rules_changed'
    baseline_samples: number; minimum_samples: number; observed: number | null
    expected: number | null; robust_scale: number | null; score: number | null
  }
}
export type CountryProfile = {
  country_code: string; country_name: string
  locations: { label: string; count: number }[]
  sources: { label: string; count: number }[]
}
export type Freshness = {
  latest_export_time_utc: string | null
  latest_export_completed_at_utc: string | null
  latest_ingestion_completed_at_utc: string | null
  latest_event_occurrence_date: string | null
  status: 'healthy' | 'no_successful_ingest' | 'source_stale' | 'ingestion_stale'
}

export function queryParams(filters: Filters, extra: Record<string, string | number> = {}) {
  const result = new URLSearchParams({ start: filters.start, end: filters.end })
  if (filters.country) result.set('country', filters.country)
  if (filters.category) result.set('category', filters.category)
  for (const [key, value] of Object.entries(extra)) result.set(key, String(value))
  return result.toString()
}

export async function request<T>(path: string, signal: AbortSignal): Promise<T> {
  const base = (import.meta.env.VITE_API_BASE_URL || '/api').replace(/\/+$/, '')
  const response = await fetch(base + path, {
    signal: AbortSignal.any([signal, AbortSignal.timeout(20_000)]), cache: 'no-store',
  })
  if (!response.ok) throw new Error(`API returned HTTP ${response.status}`)
  if (!response.headers.get('content-type')?.includes('application/json')) {
    throw new Error('The API did not return JSON')
  }
  return response.json()
}

export function getEvents(filters: Filters, signal: AbortSignal, cursor?: Cursor) {
  return request<EventPage>(`/events?${queryParams(filters, { limit: 20, ...cursor })}`, signal)
}
