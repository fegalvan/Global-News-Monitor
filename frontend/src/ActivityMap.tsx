import { useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import { feature } from 'topojson-client'
import type { GeometryCollection, Topology } from 'topojson-specification'
import type { FeatureCollection, MultiPolygon, Polygon } from 'geojson'
import world from 'world-atlas/countries-110m.json'
import { Maximize } from 'lucide-react'
import { queryParams, type Country, type Filters, type MapData } from './api'
import { useResource } from './useDashboard'
import { countryBands, countryForShape } from './mapLayer'
import { count } from './format'
import { cellOrigin, mapPolygon } from './mapGeometry'
import 'leaflet/dist/leaflet.css'

const topology = world as unknown as Topology<{ countries: GeometryCollection<{ name: string }> }>
const sourceBoundaries = feature(topology, topology.objects.countries) as FeatureCollection<Polygon | MultiPolygon, { name: string }>
const boundaries: FeatureCollection<MultiPolygon, { name: string }> = {
  type: 'FeatureCollection',
  features: sourceBoundaries.features.filter(({ properties }) => properties.name !== 'Antarctica').map((country) => {
    const geometry = country.geometry
    const polygons = geometry.type === 'Polygon' ? [geometry.coordinates] : geometry.coordinates
    return { ...country, geometry: { type: 'MultiPolygon', coordinates: polygons.flatMap(mapPolygon) } }
  }),
}
const worldBounds = L.latLngBounds([-90, -180], [90, 180])
const regions: { id: string; label: string; bounds: L.LatLngBoundsExpression }[] = [
  { id: 'global', label: 'Global', bounds: [[-90, -180], [90, 180]] },
  { id: 'americas', label: 'Americas', bounds: [[-56, -135], [70, -32]] },
  { id: 'europe', label: 'Europe', bounds: [[35, -12], [71, 42]] },
  { id: 'mena', label: 'MENA', bounds: [[12, -18], [43, 62]] },
  { id: 'asia', label: 'Asia-Pac', bounds: [[-46, 60], [60, 178]] },
  { id: 'africa', label: 'Africa', bounds: [[-36, -20], [37, 52]] },
]
const bands = [
  { max: 1, color: '#3a89a8', opacity: 1, label: '1' },
  { max: 9, color: '#4cc4de', opacity: 1, label: '2–9' },
  { max: 49, color: '#f0c45e', opacity: 1, label: '10–49' },
  { max: 199, color: '#ef9a4e', opacity: 1, label: '50–199' },
  { max: Infinity, color: '#c9382f', opacity: 1, label: '200+' },
]
type Props = {
  filters: Filters | null
  countries: Country[]
  totals?: Country[]
  truncated?: boolean
  activeCountry: string
  onCountry: (code: string) => void
  pending: boolean
  geolocated?: number
  refresh: number
}

function tooltip(text: string) {
  const element = document.createElement('span')
  element.textContent = text
  return element
}

export default function ActivityMap({ filters, countries, totals, truncated, activeCountry, onCountry, pending, geolocated, refresh }: Props) {
  const container = useRef<HTMLDivElement>(null)
  const map = useRef<L.Map | null>(null)
  const geography = useRef<L.GeoJSON | null>(null)
  const worldView = useRef(true)
  const [bounds, setBounds] = useState({ south: -90, west: -180, north: 90, east: 180 })
  const [byCountry, setByCountry] = useState(false)
  const [region, setRegion] = useState('global')
  const viewport = useResource<MapData>(filters && !byCountry ? `/map?${queryParams(filters, bounds)}` : null, refresh)
  const data = viewport.data

  useEffect(() => {
    if (!container.current) return
    const instance = L.map(container.current, {
      crs: L.CRS.EPSG4326,
      zoomSnap: 0.1, zoomDelta: 0.6, minZoom: -2, maxZoom: 7,
      scrollWheelZoom: false, doubleClickZoom: false,
      maxBounds: [[-90, -215], [90, 215]], maxBoundsViscosity: 0.75,
      zoomControl: false,
    })
    map.current = instance
    instance.fitBounds(worldBounds, { padding: [12, 10], animate: false })
    instance.on('dragstart boxzoomstart', () => { worldView.current = false })
    let moveTimeout: number | undefined
    instance.on('moveend', () => {
      window.clearTimeout(moveTimeout)
      moveTimeout = window.setTimeout(() => {
        const view = worldView.current ? worldBounds : instance.getBounds()
        const next = {
          south: Math.max(-90, Math.floor(view.getSouth() * 100) / 100),
          west: Math.max(-180, Math.floor(view.getWest() * 100) / 100),
          north: Math.min(90, Math.ceil(view.getNorth() * 100) / 100),
          east: Math.min(180, Math.ceil(view.getEast() * 100) / 100),
        }
        if (next.south < next.north && next.west < next.east) setBounds(next)
      }, 180)
    })
    const graticule = L.layerGroup().addTo(instance)
    const gridStyle = { color: '#24384c', opacity: 0.82, weight: 1, dashArray: '2 6', interactive: false }
    for (const lat of [-60, -30, 0, 30, 60]) L.polyline([[lat, -180], [lat, 180]], gridStyle).addTo(graticule)
    for (const lon of [-120, -60, 0, 60, 120]) L.polyline([[-85, lon], [85, lon]], gridStyle).addTo(graticule)

    geography.current = L.geoJSON(boundaries).addTo(instance)
    const pane = instance.createPane('eventCells')
    pane.style.zIndex = '430'
    pane.style.pointerEvents = 'none'
    instance.attributionControl.setPrefix(false)
    instance.attributionControl.addAttribution('Natural Earth')
    const resize = new ResizeObserver(() => {
      instance.invalidateSize({ pan: false })
      if (worldView.current) instance.fitBounds(worldBounds, { padding: [12, 10], animate: false })
    })
    resize.observe(container.current)
    return () => {
      window.clearTimeout(moveTimeout)
      resize.disconnect()
      instance.remove()
      map.current = null
    }
  }, [])

  useEffect(() => {
    const layer = geography.current
    if (!layer) return
    layer.eachLayer((item) => {
      const shape = item as L.Polygon & { feature: (typeof boundaries.features)[number] }
      const name = shape.feature.properties.name
      const { target, value } = countryForShape(name, countries, totals)
      const selected = target?.country_code === activeCountry
      const fillColor = byCountry
        ? (value ? countryBands.find(band => value <= band.max)!.color : '#1c2d3d')
        : selected ? '#235a72' : '#1c2d3d'
      const color = selected ? '#48c0d8' : byCountry ? '#0c151f' : '#3a556e'
      const weight = selected ? 1.8 : 0.7
      shape.setStyle({ color, fillColor, fillOpacity: 1, weight })
      shape.unbindTooltip()
      shape.off('click mouseover mouseout')
      const label = target ? `${target.country_name} (${target.country_code})` : name
      const total = byCountry ? value ? ` · ${count(value)} records` : ' · No mapped total' : ''
      shape.getElement()?.setAttribute('aria-label', label + total)
      shape.bindTooltip(tooltip(label + total + (target ? ' · Open profile' : '')))
      if (target?.country_code) {
        const code = target.country_code
        shape.on('click', () => onCountry(code))
        shape.on('mouseover', () => shape.setStyle({ color: '#7ad6ea', weight: 1.6 }))
        shape.on('mouseout', () => shape.setStyle({ color, weight }))
      }
    })
  }, [countries, totals, byCountry, activeCountry, onCountry])

  useEffect(() => {
    const instance = map.current
    if (!instance || !data?.cells.length) return
    const size = data.cell_degrees
    const pane = instance.getPane('eventCells')!
    const canvas = L.DomUtil.create('canvas', 'leaflet-layer', pane)
    canvas.setAttribute('aria-hidden', 'true')
    const context = canvas.getContext('2d')
    const renderedCells = data.cells
    const cellCounts = new Map(renderedCells.map((cell) => [`${cell.grid_south}:${cell.grid_west}`, cell.count]))
    const hover = L.tooltip({ direction: 'top', offset: [0, -10] })
    let frame = 0

    function draw() {
      if (!instance || !context) return
      const { x: width, y: height } = instance.getSize()
      const ratio = Math.min(devicePixelRatio || 1, 2)
      canvas.width = width * ratio
      canvas.height = height * ratio
      canvas.style.width = `${width}px`
      canvas.style.height = `${height}px`
      L.DomUtil.setPosition(canvas, instance.containerPointToLayerPoint([0, 0]))
      context.scale(ratio, ratio)
      for (const cell of renderedCells) {
        const topLeft = instance.latLngToContainerPoint([
          Math.min(cell.grid_south + size, bounds.north), Math.max(cell.grid_west, bounds.west),
        ])
        const bottomRight = instance.latLngToContainerPoint([
          Math.max(cell.grid_south, bounds.south), Math.min(cell.grid_west + size, bounds.east),
        ])
        if (bottomRight.x < 0 || bottomRight.y < 0 || topLeft.x > width || topLeft.y > height) continue
        const band = bands.find(({ max }) => cell.count <= max)!
        context.fillStyle = band.color
        context.globalAlpha = band.opacity
        const cellWidth = bottomRight.x - topLeft.x
        const cellHeight = bottomRight.y - topLeft.y
        context.fillRect(topLeft.x, topLeft.y, Math.max(1, cellWidth - 0.4), Math.max(1, cellHeight - 0.4))
      }
    }

    function scheduleDraw() {
      cancelAnimationFrame(frame)
      frame = requestAnimationFrame(draw)
    }
    function showCell({ latlng }: L.LeafletMouseEvent) {
      const { lat, lng } = latlng
      const inside = lat >= bounds.south && lat <= bounds.north && lng >= bounds.west && lng <= bounds.east
      const total = inside && cellCounts.get(`${cellOrigin(lat, -90, size)}:${cellOrigin(lng, -180, size)}`)
      if (total && instance) {
        hover.setLatLng(latlng).setContent(tooltip(`${count(total)} event records · ${size}° grid`)).addTo(instance)
      } else {
        hover.remove()
      }
    }
    function hideCell() { hover.remove() }

    scheduleDraw()
    instance.on('move zoom resize viewreset', scheduleDraw)
    instance.on('mousemove', showCell)
    instance.on('mouseout movestart', hideCell)
    return () => {
      cancelAnimationFrame(frame)
      instance.off('move zoom resize viewreset', scheduleDraw)
      instance.off('mousemove', showCell)
      instance.off('mouseout movestart', hideCell)
      hideCell()
      canvas.remove()
    }
  }, [bounds, data])

  function returnToWorld() {
    worldView.current = true
    setRegion('global')
    map.current?.fitBounds(worldBounds, { padding: [12, 10], animate: false })
  }

  function focusRegion(id: string, targetBounds: L.LatLngBoundsExpression) {
    setRegion(id)
    if (id === 'global') {
      worldView.current = true
      map.current?.fitBounds(worldBounds, { padding: [12, 10], animate: false })
      return
    }
    worldView.current = false
    map.current?.fitBounds(targetBounds, { padding: [10, 10], animate: false })
  }

  function zoom(direction: 1 | -1) {
    worldView.current = false
    if (direction === 1) map.current?.zoomIn()
    else map.current?.zoomOut()
  }
  return (
    <>
      <div className="map-toolbar">
        <div className="region-switch" role="group" aria-label="Focus map region">
          {regions.map(({ id, label, bounds: targetBounds }) => (
            <button type="button" key={id} aria-pressed={region === id}
              onClick={() => focusRegion(id, targetBounds)}>{label}</button>
          ))}
        </div>
        <div className="map-layer-switch" role="group" aria-label="Map layer">
          <button type="button" aria-pressed={!byCountry} onClick={() => setByCountry(false)}>Grid</button>
          <button type="button" aria-pressed={byCountry} onClick={() => setByCountry(true)}>Countries</button>
        </div>
      </div>
      <div className="map-frame">
        <div className="leaflet-host" ref={container} role="region" aria-label="Interactive world map of GDELT event activity" />
        <div className="map-controls" role="group" aria-label="Map controls">
          <button type="button" aria-label="Zoom in" title="Zoom in" onClick={() => zoom(1)}>+</button>
          <button type="button" aria-label="Zoom out" title="Zoom out" onClick={() => zoom(-1)}>−</button>
          <button type="button" aria-label="Reset map view" title="Reset map view" onClick={returnToWorld}><Maximize size={15} /></button>
        </div>
        {(byCountry ? !totals?.length : !data?.cells.length) && (
          <div className="map-message" role={(!byCountry && viewport.error) || !filters ? 'alert' : 'status'}>
            {pending || (!byCountry && viewport.loading) ? 'Loading mapped activity…' : (!byCountry && viewport.error) || !filters
              ? 'Mapped activity unavailable' : 'No mapped events in this view'}
          </div>
        )}
      </div>
      <div className="map-footer">
        <div className="map-legend" aria-label="Event count legend">
          <span>Records per {byCountry ? 'country' : 'cell'}</span>
          {(byCountry ? countryBands : bands).map(({ color, label }) => <span key={label}><i style={{ background: color }} />{label}</span>)}
        </div>
        {byCountry ? <span>Full selection, including records without coordinates. Gray indicates no mapped total.
          {truncated && ' Only the top 250 country codes are available.'}</span> :
        <span>{data && `${count(data.viewport_events)} in view${geolocated !== undefined
          ? ` of ${count(geolocated)} with coordinates` : ''} · ${data.cell_degrees}° grid`}</span>}
      </div>
    </>
  )
}
