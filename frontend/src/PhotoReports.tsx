import { ArrowUpRight, Camera, CloudSun, Globe2, Radio, Satellite } from 'lucide-react'
import type { EarthImageMeta, EarthquakeFeed, WeatherFeed } from './api'
import { utc } from './format'
import { useResource } from './useDashboard'
import magadi from './photos/magadi.jpg'
import cyclones from './photos/cyclones.jpg'
import himalayas from './photos/himalayas.jpg'

const archiveReports = [
  {
    path: 'many-shades-of-lake-magadi', date: '15 Dec 2026', place: 'Kenya',
    title: 'Why Lake Magadi changes color', image: magadi,
    alt: 'Pink and green patches in the long, narrow lake between brown ridges.',
    credit: 'Lauren Dauphin, NASA Earth Observatory · USGS Landsat',
  },
  {
    path: 'twin-cyclones-opposite-spin', date: '11 Dec 2026', place: 'Indian Ocean',
    title: 'Two cyclones spin in opposite directions', image: cyclones,
    alt: 'Two spirals of white clouds on opposite sides of the equator.',
    credit: 'Michala Garrison, NASA Earth Observatory · VIIRS / JPSS',
  },
  {
    path: 'alpenglow-bathes-himalayas-in-gold', date: '30 Nov 2026', place: 'Himalayas',
    title: 'The last light on the highest peaks', image: himalayas,
    alt: 'Golden ridges above valleys in shadow, photographed from the space station.',
    credit: 'ISS Crew Earth Observations, NASA Johnson · ISS075-E-267074',
  },
]

// Verified official HTTPS landing pages only — no embeds, no autoplay, no aggregators.
const officialChannels = [
  {
    group: 'Earth & Weather',
    icon: Satellite,
    links: [
      { label: 'NASA Worldview', url: 'https://worldview.earthdata.nasa.gov/', note: 'Near-real-time satellite layers' },
      { label: 'NOAA GOES-19 (East)', url: 'https://www.star.nesdis.noaa.gov/goes/fulldisk_band.php?band=GEOCOLOR&length=12&sat=G19', note: 'Americas · 10-min imagery' },
      { label: 'NOAA GOES-18 (West)', url: 'https://www.star.nesdis.noaa.gov/goes/fulldisk.php?sat=G18', note: 'Pacific · 10-min imagery' },
      { label: 'NASA FIRMS Fires', url: 'https://firms.modaps.eosdis.nasa.gov/map/', note: 'Active thermal anomalies' },
    ],
  },
  {
    group: 'Hazards & Cameras',
    icon: Camera,
    links: [
      { label: 'USGS Earthquake Map', url: 'https://earthquake.usgs.gov/earthquakes/map/', note: 'Official global seismic catalog' },
      { label: 'Copernicus EMS', url: 'https://mapping.emergency.copernicus.eu/', note: 'EU emergency activation maps' },
      { label: 'USGS Hawaii Volcano Cams', url: 'https://hvo.wr.usgs.gov/cams/', note: 'Official observatory cameras' },
      { label: 'Fintraffic Open Cameras', url: 'https://www.digitraffic.fi/en/', note: 'CC-licensed road & weather cams' },
    ],
  },
  {
    group: 'Space & Broadcasts',
    icon: Radio,
    links: [
      { label: 'NASA Live & NASA+', url: 'https://www.nasa.gov/live/', note: 'Official space & launch stream' },
      { label: 'NASA Launch Schedule', url: 'https://www.nasa.gov/events/', note: 'Upcoming mission windows' },
      { label: 'SpaceX Webcasts', url: 'https://www.spacex.com/webcast', note: 'Mission live/recorded page' },
      { label: 'UN Web TV / Live', url: 'https://webtv.un.org/en', note: 'Official diplomatic sessions' },
    ],
  },
]

export function PhotoReports({ refresh = 0 }: { refresh?: number } = {}) {
  const weather = useResource<WeatherFeed>('/observations/weather', refresh)
  const quakes = useResource<EarthquakeFeed>('/observations/earthquakes', refresh)
  const epic = useResource<EarthImageMeta>('/observations/earth-image', refresh)

  const latestQuakes = (quakes.data?.items ?? []).slice(0, 5)
  const epicImgSrc = epic.data?.image_url

  return (
    <section className="photo-reports" id="observations" aria-labelledby="photo-title">
      <div className="photo-reports-head">
        <div>
          <span className="panel-tag">Independent observation stream</span>
          <h2 id="photo-title">World Window & Observations</h2>
        </div>
        <p>Recent public telemetry (cached · see Checked times), official links, and dated Earth captures · Separate from GDELT news records</p>
      </div>

      <div className="obs-live-grid">
        <article className="obs-card obs-epic">
          <div className="obs-card-head">
            <span><Globe2 size={14} aria-hidden="true" /> Full-disk Earth (NASA EPIC)</span>
            {epic.data && (
              <span className={epic.data.stale ? 'obs-badge obs-stale' : 'obs-badge'}>
                {epic.data.stale ? 'Cached' : 'Observation'}
              </span>
            )}
          </div>
          {epic.data && epicImgSrc ? (
            <>
              <div className="obs-epic-frame">
                <img src={epicImgSrc} alt={`${epic.data.caption || 'Earth full-disk view'} photographed by DSCOVR EPIC on ${utc(epic.data.captured_at)}`}
                  width="320" height="320" loading="lazy"
                  onError={(event) => { event.currentTarget.hidden = true }} />
              </div>
              <p className="obs-meta">Captured {utc(epic.data.captured_at)}</p>
              <a href={epic.data.source_url} target="_blank" rel="noopener noreferrer">
                {epic.data.credit} <ArrowUpRight size={13} aria-hidden="true" />
              </a>
              <small>Checked {utc(epic.data.checked_at)} · Served same-origin via API cache</small>
            </>
          ) : (
            <p className="obs-empty">
              {epic.error ? 'Live NASA EPIC image unavailable right now. Browse the static NASA Earth Observatory archive below.'
                : 'Loading latest sunlit Earth metadata…'}
            </p>
          )}
        </article>

        <article className="obs-card">
          <div className="obs-card-head">
            <span><CloudSun size={14} aria-hidden="true" /> Airport Weather (NOAA METAR)</span>
            {weather.data && (
              <span className={weather.data.stale ? 'obs-badge obs-stale' : 'obs-badge'}>
                {weather.data.stale ? 'Stale' : 'Hourly obs'}
              </span>
            )}
          </div>
          {weather.data ? (
            <>
              <ul className="obs-weather-list">
                {weather.data.items.map((st) => (
                  <li key={st.icao}>
                    <span className="obs-city">{st.city} <small>{st.icao}</small></span>
                    <strong>{st.temperature_c !== null ? `${st.temperature_c.toFixed(1)}°C` : '—'}</strong>
                    <span className="obs-time">{st.observed_at ? `${st.observed_at.slice(11, 16)} UTC` : 'no obs'}</span>
                  </li>
                ))}
              </ul>
              <small className="obs-foot">
                Checked {utc(weather.data.checked_at)} ·{' '}
                <a href={weather.data.source_url} target="_blank" rel="noopener noreferrer">NOAA Aviation Weather</a>
              </small>
            </>
          ) : (
            <p className="obs-empty">
              {weather.error ? 'Airport observations unavailable right now.' : 'Loading station observations…'}
            </p>
          )}
        </article>

        <article className="obs-card">
          <div className="obs-card-head">
            <span><Satellite size={14} aria-hidden="true" /> Earthquakes M4.5+ (USGS 24h)</span>
            {quakes.data && (
              <span className={quakes.data.stale ? 'obs-badge obs-stale' : 'obs-badge'}>
                {quakes.data.stale ? 'Stale' : `${quakes.data.items.length} listed`}
              </span>
            )}
          </div>
          {quakes.data ? (
            latestQuakes.length > 0 ? (
              <>
                <ul className="obs-quake-list">
                  {latestQuakes.map((q) => (
                    <li key={q.id}>
                      <strong className="obs-mag">M{q.magnitude?.toFixed(1) ?? '?'}</strong>
                      <div>
                        <a href={q.url} target="_blank" rel="noopener noreferrer">
                          {q.place} <ArrowUpRight size={12} aria-hidden="true" />
                        </a>
                        <small>
                          {q.time_utc ? utc(q.time_utc) : 'Time unavailable'}
                          {q.status ? ` · ${q.status}` : ''}
                        </small>
                      </div>
                    </li>
                  ))}
                </ul>
                <small className="obs-foot">
                  Showing {latestQuakes.length} of {quakes.data.items.length} · Toggle on the map above ·{' '}
                  <a href={quakes.data.source_url} target="_blank" rel="noopener noreferrer">All USGS quakes</a>
                </small>
              </>
            ) : <p className="obs-empty">No M4.5+ earthquakes reported in the past 24 hours.</p>
          ) : (
            <p className="obs-empty">
              {quakes.error ? 'USGS earthquake feed unavailable right now.' : 'Loading seismic feed…'}
            </p>
          )}
        </article>
      </div>

      <div className="obs-links-grid" aria-label="Official external live and observation links">
        {officialChannels.map(({ group, icon: Icon, links }) => (
          <div className="obs-link-col" key={group}>
            <h3><Icon size={13} aria-hidden="true" /> {group}</h3>
            <ul>
              {links.map((item) => (
                <li key={item.url}>
                  <a href={item.url} target="_blank" rel="noopener noreferrer">
                    <span>{item.label}</span>
                    <ArrowUpRight size={13} aria-hidden="true" />
                  </a>
                  <small>{item.note} · External official site</small>
                </li>
              ))}
            </ul>
          </div>
        ))}
      </div>

      <div className="obs-archive-head">
        <h3>Static Archive · Featured NASA Earth Observatory Captures</h3>
        <small>Editorial captures dated individually — not live feeds and not linked to filtered articles</small>
      </div>
      <div className="obs-archive-grid">
        {archiveReports.map(report => (
          <article key={report.path}>
            <img src={report.image} alt={report.alt} width="640" height="427" loading="lazy"
              onError={event => { event.currentTarget.hidden = true }} />
            <span className="photo-meta">{report.place} · {report.date}</span>
            <h3>
              <a href={`https://science.nasa.gov/earth/earth-observatory/${report.path}/`} target="_blank" rel="noopener noreferrer">
                {report.title} <ArrowUpRight size={15} aria-hidden="true" /><span className="sr-only"> (opens in a new tab)</span>
              </a>
            </h3>
            <small>{report.credit}</small>
          </article>
        ))}
      </div>
    </section>
  )
}
