import { useEffect, useRef, useState, type ReactNode } from 'react'
import { ArrowUpRight, Camera, Radio, RefreshCw, Satellite } from 'lucide-react'
import type { EarthImageMeta, EarthquakeFeed, WeatherFeed } from './api'
import { utc } from './format'
import { useResource } from './useDashboard'
import type { AlertFeed, EventFeed, LaunchFeed, ObservationFeed, SatelliteFeed } from './windowFeeds'
import './worldWindow.css'

const frames = {
  east: { name: 'Americas', title: 'GOES-19 · East', path: '/observations/goes/east' },
  west: { name: 'Pacific', title: 'GOES-18 · West', path: '/observations/goes/west' },
  epic: { name: 'Sunlit Earth', title: 'DSCOVR · EPIC', path: '/observations/earth-image' },
}
const reports = {
  events: 'Natural events', earthquakes: 'Quakes', weather: 'Weather', alerts: 'US alerts', launches: 'Launches',
}
type Report = keyof typeof reports
type Frame = keyof typeof frames

function Source({ href, children }: { href: string; children: ReactNode }) {
  return <a href={href} target="_blank" rel="noopener noreferrer">{children}{' '}
    <ArrowUpRight size={13} aria-hidden="true" /><span className="sr-only"> (opens in a new tab)</span>
  </a>
}

function Checked({ feed }: { feed: ObservationFeed }) {
  return <span className="ww-checked">{feed.stale && <strong>Stale · </strong>}Checked {utc(feed.checked_at)}</span>
}

function EarthView({ refresh, active }: { refresh: number; active: boolean }) {
  const [frame, setFrame] = useState<Frame>('east')
  const [failed, setFailed] = useState('')
  const { path, title } = frames[frame]
  const request = useResource<EarthImageMeta | SatelliteFeed>(path, refresh, active)
  const feed = request.data ?? (request.snapshot?.path === path ? request.snapshot.data : undefined)
  const epic = feed && 'captured_at' in feed
  const unavailable = request.error || (feed && failed === `${feed.image_url}:${refresh}`)
  return <figure className="ww-earth">
    <div className="ww-selector" role="group" aria-label="Satellite view">
      {(Object.keys(frames) as Frame[]).map(id =>
        <button type="button" key={id} aria-pressed={frame === id}
          onClick={() => { setFailed(''); setFrame(id) }}>{frames[id].name}</button>)}
    </div>
    <div className="ww-frame">
      {feed && !unavailable ? <img key={feed.image_url} src={feed.image_url} loading="lazy" decoding="async"
        width={epic ? 320 : 678} height={epic ? 320 : 678}
        alt={epic ? feed.caption : `GeoColor satellite composite over the ${frames[frame].name}`}
        onError={() => setFailed(`${feed.image_url}:${refresh}`)} /> :
        <p role="status">{unavailable ? 'This frame is unavailable. Try another view or open the source.' : 'Checking satellite image…'}</p>}
    </div>
    <figcaption>
      <div className="ww-sensor"><strong>{title}</strong>
        {feed && <Checked feed={feed} />}</div>
      {feed && !unavailable && <p>{epic ? `Captured ${utc(feed.captured_at)}`
        : feed.published_at ? `File updated ${utc(feed.published_at)}` : 'File update time unknown'}</p>}
      <Source href={feed?.source_url ?? (frame === 'epic' ? 'https://epic.gsfc.nasa.gov/' :
        `https://www.star.nesdis.noaa.gov/goes/fulldisk.php?sat=${frame === 'east' ? 'G19' : 'G18'}`)}>
        {frame === 'epic' ? 'NASA EPIC Team / NOAA DSCOVR' : 'CIRA/NOAA GeoColor · View loop'}
      </Source>
      <small>{frame === 'epic' ? 'The latest published sunlit view can be several days old.'
        : 'Daytime color and nighttime infrared. City lights come from a reference layer.'}</small>
    </figcaption>
  </figure>
}

function LaunchTime({ net, precision }: { net: string; precision: string }) {
  const when = new Date(net)
  const month = when.toLocaleDateString('en-GB', { timeZone: 'UTC', month: 'short', year: 'numeric' })
  const day = `${when.getUTCDate()} ${month}`
  // NET is a lower bound. A month-level estimate is not a midnight appointment.
  const date = precision === 'Minute' || precision === 'Second' ? utc(net)
    : precision === 'Hour' ? `${day} · ${net.slice(11, 13)}h UTC`
    : precision === 'Day' ? day : precision === 'Month' ? month : `from ${day} (${precision.toLowerCase()} precision)`
  return <time dateTime={net}>{date}</time>
}

function ReportBody({ kind, active, refresh }: { kind: Report; active: boolean; refresh: number }) {
  const events = useResource<EventFeed>('/observations/events', refresh, active && kind === 'events')
  const quakes = useResource<EarthquakeFeed>('/observations/earthquakes', refresh, active && kind === 'earthquakes')
  const weather = useResource<WeatherFeed>('/observations/weather', refresh, active && kind === 'weather')
  const alerts = useResource<AlertFeed>('/observations/alerts', refresh, active && kind === 'alerts')
  const launches = useResource<LaunchFeed>('/observations/launches', refresh, active && kind === 'launches')
  const current = { events, earthquakes: quakes, weather, alerts, launches }[kind]
  const sources = {
    events: ['NASA EONET', 'https://eonet.gsfc.nasa.gov/'],
    earthquakes: ['USGS earthquake map', 'https://earthquake.usgs.gov/earthquakes/map/'],
    weather: ['NOAA Aviation Weather', 'https://aviationweather.gov/'],
    alerts: ['National Weather Service', 'https://www.weather.gov/'],
    launches: ['The Space Devs · Launch Library 2', 'https://thespacedevs.com/llapi'],
  }
  const [label, href] = sources[kind]
  const [more, setMore] = useState(false)
  const feed = current.data ?? current.snapshot?.data
  const limit = more ? 25 : 5
  return <>
    <div className="ww-source">
      <Source href={href}>{label}</Source>
      {feed && <Checked feed={feed} />}
    </div>
    {kind === 'alerts' && <p className="ww-note">Sample of immediate severe or extreme US notices. Check the National Weather Service for current warnings.</p>}
    {current.error ? <p className="ww-message" role="status">Feed unavailable. Open the source above or retry with Refresh.</p>
      : !feed ? <p className="ww-message" role="status">Checking {label}…</p>
        : <>
          {kind === 'events' && <>
            <p className="ww-note">Open events from a 30-day sample. Select a location to see satellite imagery from that date in NASA Worldview.</p>
            <ul>{(events.data ?? events.snapshot?.data)?.items.slice(0, limit).map(item =>
              <li key={item.id}><div><Source href={item.url}>{item.title}</Source>
                <small>{item.category} · {item.latitude.toFixed(2)}°, {item.longitude.toFixed(2)}°</small></div>
                <time dateTime={item.observed_at}>{utc(item.observed_at)}</time>
              </li>)}</ul>
          </>}
          {kind === 'earthquakes' && <>
            <p className="ww-note">Magnitude 4.5 and above in the past 24 hours. USGS can revise these readings.</p>
            <ul>{(quakes.data ?? quakes.snapshot?.data)?.items.slice(0, limit).map(item =>
              <li key={item.id}><div><strong className="ww-mag">M{item.magnitude?.toFixed(1) ?? '?'}</strong>
                <Source href={item.url}>{item.place}</Source>
                <small>{item.status ?? 'Status unknown'}{item.depth_km !== null && ` · ${item.depth_km.toFixed(1)} km deep`}</small></div>
                <time>{utc(item.time_utc)}</time>
              </li>)}</ul>
          </>}
          {kind === 'weather' && <>
            <p className="ww-note">Temperature at each airport, with the station’s own observation time.</p>
            <ul>{(weather.data ?? weather.snapshot?.data)?.items.map(st =>
              <li key={st.icao}><div>{st.city} <span className="ww-code">{st.icao}</span></div>
                <strong>{st.temperature_c === null ? '—' : `${st.temperature_c.toFixed(1)} °C`}</strong>
                <time>{st.observed_at ? utc(st.observed_at) : 'No observation'}</time>
              </li>)}</ul>
          </>}
          {kind === 'alerts' && <ul>{(alerts.data ?? alerts.snapshot?.data)?.items.slice(0, limit).map(item =>
            <li key={item.id}><div><strong className="ww-mag">{item.severity}</strong>{item.event}
              <small>{item.area}</small><Source href={item.url}>NWS bulletin (JSON)</Source></div>
              <div><time>Sent {utc(item.sent)}</time><time>Until {utc(item.expires)}</time></div>
            </li>)}</ul>}
          {kind === 'launches' && <>
            <p className="ww-note">Scheduled targets, no earlier than shown. Times can change. Open a mission for details and available webcasts.</p>
            <ul>{(launches.data ?? launches.snapshot?.data)?.items.map(item =>
              <li key={item.id}><div><Source href={item.url}>{item.name}</Source><small>{item.status}</small></div>
                <LaunchTime net={item.net} precision={item.precision} />
              </li>)}</ul>
          </>}
          {!feed.items.length && <p className="ww-message">No matching entries in this sample.</p>}
          {kind !== 'weather' && feed.items.length > 5 &&
            <button type="button" className="ww-more" aria-expanded={more}
              onClick={() => setMore(!more)}>{more ? 'Show fewer' : `Show all ${feed.items.length} in sample`}</button>}
        </>}
  </>
}

const watch = [
  { label: 'News & public sessions', icon: Radio, links: [
    ['France 24', 'https://www.france24.com/en/live'],
    ['DW English', 'https://www.dw.com/en/live-tv/channel-english'],
    ['UN Web TV', 'https://webtv.un.org/en'],
    ['NASA Live', 'https://www.nasa.gov/live/'],
  ] },
  { label: 'Field cameras', icon: Camera, links: [
    ['Kīlauea · USGS', 'https://www.usgs.gov/volcanoes/kilauea/webcams'],
    ['Yellowstone · NPS', 'https://www.nps.gov/yell/learn/photosmultimedia/webcams.htm'],
    ['Finnish roads · Fintraffic', 'https://www.digitraffic.fi/en/road-traffic/'],
  ] },
  { label: 'Space & Earth', icon: Satellite, links: [
    ['NASA events', 'https://www.nasa.gov/events/'],
    ['SpaceX missions', 'https://www.spacex.com/launches/'],
    ['FIRMS heat detections', 'https://firms.modaps.eosdis.nasa.gov/map/'],
    ['Copernicus EMS', 'https://mapping.emergency.copernicus.eu/'],
  ] },
]

export function PhotoReports({ refresh = 0 }: { refresh?: number } = {}) {
  const panel = useRef<HTMLElement>(null)
  const [kind, setKind] = useState<Report>('events')
  const [active, setActive] = useState(false)
  const [tick, setTick] = useState(0)
  useEffect(() => {
    const observer = new IntersectionObserver(([entry]) => setActive(entry.isIntersecting), { rootMargin: '200px' })
    if (panel.current) observer.observe(panel.current)
    return () => observer.disconnect()
  }, [])
  useEffect(() => {
    if (!active) return
    const timer = window.setInterval(() => {
      if (!document.hidden) setTick(t => t + 1)
    }, 300_000)
    return () => window.clearInterval(timer)
  }, [active])
  return <section className="world-window" ref={panel} id="observations" aria-labelledby="window-title">
    <div className="ww-header">
      <div><h2 id="window-title">World Window</h2>
        <p>Worldwide observations and schedules, independent of your news filters.</p></div>
      <button type="button" className="ww-more" onClick={() => setTick(t => t + 1)}><RefreshCw size={14} aria-hidden="true" /> Refresh</button>
    </div>
    <div className="ww-layout">
      <EarthView refresh={refresh + tick} active={active} />
      <div className="ww-reports">
        <div className="ww-selector" role="group" aria-label="Observation feed">
          {(Object.keys(reports) as Report[]).map(id =>
            <button type="button" key={id} aria-pressed={kind === id}
              onClick={() => setKind(id)}>{reports[id]}</button>)}
        </div>
        <ReportBody key={kind} kind={kind} active={active} refresh={refresh + tick} />
      </div>
    </div>
    <div className="ww-watch">
      <p>Watch at the source <small>External sites · live, scheduled or recorded</small></p>
      {watch.map(({ label, icon: Icon, links }) => <div key={label}>
        <h3><Icon size={15} aria-hidden="true" />{label}</h3>
        {links.map(([name, href]) => <Source key={name} href={href}>{name}</Source>)}
      </div>)}
    </div>
  </section>
}

