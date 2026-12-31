export type ObservationFeed = { checked_at: string; stale: boolean; source_url: string }
export type NaturalEvent = {
  id: string; title: string; category: string; latitude: number; longitude: number
  observed_at: string; url: string
}
export type EventFeed = ObservationFeed & { items: NaturalEvent[] }
export type AlertFeed = ObservationFeed & {
  items: { id: string; event: string; area: string; severity: string; sent: string; expires: string; url: string }[]
}
export type LaunchFeed = ObservationFeed & {
  items: { id: string; name: string; status: string; net: string; precision: string; url: string }[]
}
export type SatelliteFeed = ObservationFeed & { image_url: string; published_at: string | null }

