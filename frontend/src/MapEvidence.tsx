import { useEffect, useState, type RefObject } from 'react'
import L from 'leaflet'
import { queryParams, type Filters } from './api'
import { count, sourceLink, utc } from './format'
import { useResource } from './useDashboard'
import type { EventFeed } from './windowFeeds'
import './MapEvidence.css'

type Pair = {
  codes: [string, string]; names: [string, string]; urls: number; hosts: number
  examples: { url: string; host: string }[]
}
type Shared = { inspected: number; truncated: boolean; since: string | null; broad_urls: number; pairs: Pair[] }
type Center = { lat: number; lon: number }

export function MapEvidence({ map, renderer, centers, filters, refresh, shared, nature, onCountry }: {
  map: RefObject<L.Map | null>; renderer: RefObject<L.SVG | null>
  centers: Map<string, Center>; filters: Filters | null; refresh: number
  shared: boolean; nature: boolean; onCountry: (code: string) => void
}) {
  const path = shared && filters ? `/shared-reporting?${queryParams(filters)}` : null
  const links = useResource<Shared>(path, refresh)
  const [focus, setFocus] = useState({ path, key: '' })
  const rows = links.data?.pairs
  const selected = rows?.find(row => focus.path === path && row.codes.join('/') === focus.key) ?? rows?.[0]
  const events = useResource<EventFeed>(nature ? '/observations/events' : null, refresh)

  useEffect(() => {
    if (!map.current || !rows) return
    const group = L.layerGroup().addTo(map.current)
    for (const row of rows) {
      const [a, b] = row.codes.map(code => centers.get(code))
      if (!a || !b) continue
      const active = row === selected
      const color = active ? '#ffe69a' : '#8cbdc9'
      // Split at the antimeridian to avoid drawing a line around the world.
      const segments: L.LatLngTuple[][] = []
      if (Math.abs(a.lon - b.lon) > 180) {
        const edge = a.lon > 0 ? 180 : -180
        const lat = a.lat + (b.lat - a.lat) * (edge - a.lon) / (b.lon + edge * 2 - a.lon)
        segments.push([[a.lat, a.lon], [lat, edge]], [[lat, -edge], [b.lat, b.lon]])
      } else segments.push([[a.lat, a.lon], [b.lat, b.lon]])
      const line = L.polyline(segments, {
        renderer: renderer.current ?? undefined, pane: 'dataOverlayPane', color,
        weight: active ? 3 : 2, opacity: active ? 1 : .55, dashArray: active ? undefined : '4 5',
        bubblingMouseEvents: false,
      }).addTo(group)
      const tip = document.createElement('span')
      tip.textContent = row.names.join(' + ') + ' · ' + row.urls + ' shared URLs'
      line.bindTooltip(tip).on('click', () => setFocus({ path, key: row.codes.join('/') }))
      if (active) for (const point of [a, b]) {
        L.circleMarker([point.lat, point.lon], {
          renderer: renderer.current ?? undefined, pane: 'dataOverlayPane', radius: 6,
          weight: 2, color, fillColor: '#09131e', fillOpacity: 1, interactive: false,
        }).addTo(group)
      }
    }
    return () => { group.remove() }
  }, [map, renderer, rows, selected, centers, path])

  useEffect(() => {
    if (!map.current || !events.data) return
    const group = L.layerGroup().addTo(map.current)
    for (const event of events.data.items) {
      const marker = L.circleMarker([event.latitude, event.longitude], {
        renderer: renderer.current ?? undefined, pane: 'dataOverlayPane', radius: 6,
        color: '#9affcb', weight: 2, fillOpacity: .5, bubblingMouseEvents: false,
      })
      const label = document.createElement('span')
      label.textContent = event.title + ' · ' + utc(event.observed_at) + (events.data.stale ? ' · stale' : '')
      const popup = document.createElement('div')
      popup.append(label.cloneNode(true), document.createElement('br'))
      const href = sourceLink(event.url)
      if (href) {
        const a = document.createElement('a')
        a.href = href
        a.textContent = 'Open NASA view ↗'
        a.target = '_blank'
        a.rel = 'noopener noreferrer'
        popup.append(a)
      }
      marker.bindTooltip(label).bindPopup(popup).addTo(group)
    }
    return () => { group.remove() }
  }, [map, renderer, events.data])

  return <>
    {nature && <p className="nature-key" role="status">● NASA EONET · {events.error ? 'Feed unavailable' :
      events.data ? `${events.data.items.length} recent points · checked ${utc(events.data.checked_at)}${events.data.stale ? ' · stale' : ''}` : 'Loading…'}
      {' '}· Independent of filters · <a href="#observations">World Window</a></p>}
    {shared && <section className="shared-reporting" aria-label="Shared reporting">
      <strong>Shared reporting</strong>
      <p>One URL, multiple GDELT locations. Lines connect country labels, not travel routes or political ties.</p>
      {links.data ? <>
        <p>{links.data.truncated ? 'Newest ' : ''}{count(links.data.inspected)} worldwide records for this period and category
          {links.data.since && ' since ' + utc(links.data.since)}. {filters?.country && 'Pairs filtered after sampling. '}
          {links.data.broad_urls > 0 && `Excluded ${links.data.broad_urls} URLs spanning more than six countries.`}</p>
        {selected ? <>
          <div className="pair-strip" role="group" aria-label="Top pairs by shared URLs">
            {rows?.map(pair => <button key={pair.codes.join('/')} aria-pressed={pair === selected}
              title={pair.names.join(' + ')} aria-label={pair.names.join(' and ') + ', ' + pair.urls + ' URLs'}
              onClick={() => setFocus({ path, key: pair.codes.join('/') })}>
              {pair.codes.join(' + ')} <b>{pair.urls}</b>
            </button>)}
          </div>
          <div aria-live="polite">
            {selected.codes.map((code, i) => <span key={code}>{i > 0 && ' + '}
              <button className="text-button" onClick={() => onCountry(code)}>{selected.names[i]}</button></span>)}
            {' · '}{selected.urls} shared URLs · {selected.hosts} hostnames
            {selected.codes.some(c => !centers.has(c)) && ' · no map anchor'}
            <div>Original links {selected.examples.map(({ url, host }, i) => {
              const href = sourceLink(url, host)
              return href && <a key={url} href={href} target="_blank" rel="noopener noreferrer">{i + 1}. {host} ↗</a>
            })}</div>
          </div>
        </> : <p role="status">No matching pairs in this sample.</p>}
      </> : <p role="status">{links.error ? 'Shared reporting unavailable. Toggle this layer to retry.' : 'Looking for shared URLs…'}</p>}
    </section>}
  </>
}
