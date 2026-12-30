import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import L from 'leaflet'
import { feature } from 'topojson-client'
import type { GeometryCollection, Topology } from 'topojson-specification'
import type { FeatureCollection, MultiPolygon, Polygon } from 'geojson'
import world110 from 'world-atlas/countries-110m.json'
import { Maximize, X } from 'lucide-react'
import { queryParams, type Country, type Filters, type MapData } from './api'
import { useResource } from './useDashboard'
import { countryBands, countryForShape } from './mapLayer'
import { count } from './format'
import { cellOrigin, mapPolygon } from './mapGeometry'
import { labelAnchor, placeLabels, type Label } from './mapLabels'
import { MapDataList } from './MapDataList'
import 'leaflet/dist/leaflet.css'

type WorldTopology = Topology<{ countries: GeometryCollection<{ name: string }> }>
type BoundaryCollection = FeatureCollection<MultiPolygon, { name: string }>
type LabelCandidate = { name: string; display: string; lat: number; lon: number; span: number }
type AtlasData = {
  detail: '110m' | '50m'
  boundaries: BoundaryCollection
  anchors: LabelCandidate[]
}

const shortNames: Record<string, string> = {
  'United States of America': 'United States',
  'Democratic Republic of the Congo': 'DR Congo',
  'Dem. Rep. Congo': 'DR Congo',
  'Central African Rep.': 'C.A.R.',
  'Bosnia and Herz.': 'Bosnia',
  'Dominican Rep.': 'Dominican Rep.',
  'Eq. Guinea': 'Eq. Guinea',
  'N. Mariana Is.': 'N. Mariana Is.',
  'Falkland Is.': 'Falkland Is.',
  'S. Sudan': 'S. Sudan',
  'United Arab Emirates': 'UAE',
  'United Kingdom': 'UK',
}

function buildAtlas(raw: unknown, detail: '110m' | '50m'): AtlasData {
  const topology = raw as WorldTopology
  const source = feature(topology, topology.objects.countries) as FeatureCollection<Polygon | MultiPolygon, { name: string }>
  const features = source.features
    .filter(({ properties }) => properties.name && properties.name !== 'Antarctica')
    .map((country) => {
      const geometry = country.geometry
      const polygons = geometry.type === 'Polygon' ? [geometry.coordinates] : geometry.coordinates
      return {
        ...country,
        geometry: { type: 'MultiPolygon' as const, coordinates: polygons.flatMap(mapPolygon) },
      }
    })
  const anchors: LabelCandidate[] = []
  for (const item of features) {
    const anchor = labelAnchor(item.geometry.coordinates)
    if (anchor.span >= 0.45) {
      const name = item.properties.name
      anchors.push({
        name,
        display: shortNames[name] ?? name,
        lat: anchor.lat,
        lon: anchor.lon,
        span: anchor.span,
      })
    }
  }
  anchors.sort((a, b) => b.span - a.span)
  return { detail, boundaries: { type: 'FeatureCollection', features }, anchors }
}

const baseAtlas = buildAtlas(world110, '110m')
let detailedAtlasPromise: Promise<AtlasData> | null = null
function loadDetailedAtlas(): Promise<AtlasData> {
  if (!detailedAtlasPromise) {
    detailedAtlasPromise = import('world-atlas/countries-50m.json')
      .then((mod) => buildAtlas(mod.default, '50m'))
      .catch((error) => {
        detailedAtlasPromise = null
        throw error
      })
  }
  return detailedAtlasPromise
}

const worldBounds = L.latLngBounds([-85, -180], [85, 180])
const regions: { id: string; label: string; bounds: L.LatLngBoundsExpression }[] = [
  { id: 'global', label: 'Global', bounds: [[-85, -180], [85, 180]] },
  { id: 'americas', label: 'Americas', bounds: [[-56, -135], [70, -32]] },
  { id: 'europe', label: 'Europe', bounds: [[35, -12], [71, 42]] },
  { id: 'mena', label: 'MENA', bounds: [[12, -18], [43, 62]] },
  { id: 'asia', label: 'Asia-Pac', bounds: [[-46, 60], [60, 178]] },
  { id: 'africa', label: 'Africa', bounds: [[-36, -20], [37, 52]] },
]

// Slightly translucent fills preserve crisp borders and coastlines underneath.
const bands = [
  { max: 1, color: '#3885a6', opacity: 0.68, label: '1' },
  { max: 9, color: '#4cc4de', opacity: 0.72, label: '2–9' },
  { max: 49, color: '#f0c45e', opacity: 0.74, label: '10–49' },
  { max: 199, color: '#ef9a4e', opacity: 0.78, label: '50–199' },
  { max: Infinity, color: '#d44237', opacity: 0.82, label: '200+' },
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

type CellInspection = {
  lat: number
  lng: number
  count: number
  size: number
  countryLabel?: string
  countryCode?: string
}

function tooltip(text: string) {
  const element = document.createElement('span')
  element.textContent = text
  return element
}

function escapeCoord(value: number, axis: 'lat' | 'lon') {
  const hemi = axis === 'lat' ? (value >= 0 ? 'N' : 'S') : value > 0 ? 'E' : value < 0 ? 'W' : ''
  return `${Math.abs(value).toFixed(1)}°${hemi}`
}

export default function ActivityMap({ filters, countries, totals, truncated, activeCountry, onCountry, pending, geolocated, refresh }: Props) {
  const container = useRef<HTMLDivElement>(null)
  const map = useRef<L.Map | null>(null)
  const geography = useRef<L.GeoJSON | null>(null)
  const borderOverlay = useRef<L.GeoJSON | null>(null)
  const highlightOverlay = useRef<L.GeoJSON | null>(null)
  const graticuleMajor = useRef<L.LayerGroup | null>(null)
  const graticuleMinor = useRef<L.LayerGroup | null>(null)
  const labelContainer = useRef<HTMLDivElement | null>(null)
  const hoverTooltip = useRef<L.Tooltip | null>(null)
  const hoveredShape = useRef<string | null>(null)
  const worldView = useRef(true)
  const lookupRef = useRef<{
    countries: Country[]
    totals?: Country[]
    byCountry: boolean
    activeCountry: string
    cellCounts: Map<string, number>
    cellSize: number
    bounds: { south: number; west: number; north: number; east: number }
  }>({
    countries, totals, byCountry: false, activeCountry,
    cellCounts: new Map(), cellSize: 1,
    bounds: { south: -90, west: -180, north: 90, east: 180 },
  })
  const atlasRef = useRef<AtlasData>(baseAtlas)

  const [atlas, setAtlas] = useState<AtlasData>(baseAtlas)
  const [atlasFailed, setAtlasFailed] = useState(false)
  const [zoomLevel, setZoomLevel] = useState(0)
  const [bounds, setBounds] = useState({ south: -90, west: -180, north: 90, east: 180 })
  const [byCountry, setByCountry] = useState(false)
  const [region, setRegion] = useState('global')
  const [inspected, setInspected] = useState<CellInspection | null>(null)

  const viewport = useResource<MapData>(filters && !byCountry ? `/map?${queryParams(filters, bounds)}` : null, refresh)
  const data = viewport.data

  const mappedCodes = useMemo(() => {
    const mapped = new Set<string>()
    for (const item of atlas.boundaries.features) {
      const { target } = countryForShape(item.properties.name, countries, totals)
      if (target?.country_code) mapped.add(target.country_code)
    }
    return mapped
  }, [atlas, countries, totals])

  const cellCounts = useMemo(() => {
    const mapByKey = new Map<string, number>()
    for (const cell of data?.cells ?? []) {
      mapByKey.set(`${cell.grid_south}:${cell.grid_west}`, cell.count)
    }
    return mapByKey
  }, [data])

  useEffect(() => {
    lookupRef.current = {
      countries,
      totals,
      byCountry,
      activeCountry,
      cellCounts,
      cellSize: data?.cell_degrees ?? 1,
      bounds,
    }
  }, [countries, totals, byCountry, activeCountry, cellCounts, data?.cell_degrees, bounds])

  useEffect(() => {
    atlasRef.current = atlas
  }, [atlas])

  const ensureDetailedAtlas = useCallback(() => {
    if (atlasRef.current.detail === '50m') return
    loadDetailedAtlas()
      .then((loaded) => {
        setAtlas(loaded)
        setAtlasFailed(false)
      })
      .catch(() => {
        setAtlasFailed(true)
      })
  }, [])

  const renderLabels = useCallback(() => {
    const instance = map.current
    const host = labelContainer.current
    if (!instance || !host) return
    const { x: width, y: height } = instance.getSize()
    const currentZoom = instance.getZoom()
    const { countries: list, totals: currentTotals, activeCountry: selectedCode } = lookupRef.current
    const minSpan = currentZoom >= 3.6 ? 0.55 : currentZoom >= 2.2 ? 1.4 : currentZoom >= 1.2 ? 3.2 : 7.5
    const candidates: Label[] = []
    for (const anchor of atlasRef.current.anchors) {
      const { target } = countryForShape(anchor.name, list, currentTotals)
      const selected = Boolean(selectedCode && target?.country_code === selectedCode)
      if (!selected && anchor.span < minSpan) continue
      const point = instance.latLngToContainerPoint([anchor.lat, anchor.lon])
      if (point.x < -30 || point.x > width + 30 || point.y < -15 || point.y > height + 15) continue
      const text = anchor.display.toUpperCase()
      const estWidth = text.length * 6.4 + 6
      candidates.push({ x: point.x, y: point.y, width: estWidth, text, selected })
    }
    // Always evaluate selected country label first so it survives collision checks.
    candidates.sort((a, b) => Number(b.selected) - Number(a.selected))
    const placed = placeLabels(candidates, width, height)
    const fragment = document.createDocumentFragment()
    for (const item of placed) {
      const el = document.createElement('span')
      el.className = item.selected ? 'map-label map-label-selected' : 'map-label'
      el.textContent = item.text
      el.style.left = `${item.x.toFixed(1)}px`
      el.style.top = `${item.y.toFixed(1)}px`
      fragment.appendChild(el)
    }
    host.replaceChildren(fragment)
  }, [])

  const updateTooltip = useCallback((latlng: L.LatLng, shapeName?: string) => {
    const instance = map.current
    const tip = hoverTooltip.current
    if (!instance || !tip) return
    const state = lookupRef.current
    let countryText = ''
    if (shapeName) {
      const { target, value } = countryForShape(shapeName, state.countries, state.totals)
      const base = target ? `${target.country_name} (${target.country_code})` : shapeName
      if (state.byCountry) {
        countryText = `${base}${value ? ` · ${count(value)} records` : ' · No mapped total'}${target ? ' · Click to filter' : ''}`
      } else {
        countryText = base
      }
    }
    let cellText = ''
    if (!state.byCountry && state.cellCounts.size > 0) {
      const { lat, lng } = latlng
      const inside = lat >= state.bounds.south && lat <= state.bounds.north && lng >= state.bounds.west && lng <= state.bounds.east
      const key = `${cellOrigin(lat, -90, state.cellSize)}:${cellOrigin(lng, -180, state.cellSize)}`
      const cellCount = inside ? state.cellCounts.get(key) : undefined
      if (cellCount) cellText = `${count(cellCount)} records · ${state.cellSize}° cell`
    }
    const parts = [countryText, cellText].filter(Boolean)
    if (!state.byCountry && shapeName && countryText) {
      const { target } = countryForShape(shapeName, state.countries, state.totals)
      if (target) parts.push('Click to filter')
    }
    if (parts.length) {
      tip.setLatLng(latlng).setContent(tooltip(parts.join(' · '))).addTo(instance)
    } else {
      tip.remove()
    }
  }, [])

  // Mount Leaflet instance and panes once.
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

    const graticulePane = instance.createPane('graticulePane')
    graticulePane.style.zIndex = '390'
    graticulePane.style.pointerEvents = 'none'

    const eventCellsPane = instance.createPane('eventCells')
    eventCellsPane.style.zIndex = '420'
    eventCellsPane.style.pointerEvents = 'none'

    const borderPane = instance.createPane('borderPane')
    borderPane.style.zIndex = '440'
    borderPane.style.pointerEvents = 'none'

    const highlightPane = instance.createPane('highlightPane')
    highlightPane.style.zIndex = '450'
    highlightPane.style.pointerEvents = 'none'

    const graticuleRenderer = L.svg({ pane: 'graticulePane' })

    const majorGroup = L.layerGroup().addTo(instance)
    const minorGroup = L.layerGroup()
    graticuleMajor.current = majorGroup
    graticuleMinor.current = minorGroup

    for (const lat of [-60, -30, 0, 30, 60]) {
      L.polyline([[lat, -180], [lat, 180]], {
        renderer: graticuleRenderer,
        color: lat === 0 ? '#2b4761' : '#1d3043',
        opacity: lat === 0 ? 0.85 : 0.68,
        weight: lat === 0 ? 1 : 0.75,
        dashArray: lat === 0 ? '4 4' : '2 6',
        interactive: false,
      }).addTo(majorGroup)
    }
    for (const lon of [-120, -60, 0, 60, 120]) {
      L.polyline([[-85, lon], [85, lon]], {
        renderer: graticuleRenderer,
        color: lon === 0 ? '#2b4761' : '#1d3043',
        opacity: lon === 0 ? 0.8 : 0.65,
        weight: lon === 0 ? 1 : 0.75,
        dashArray: lon === 0 ? '4 4' : '2 6',
        interactive: false,
      }).addTo(majorGroup)
    }
    for (let lat = -80; lat <= 80; lat += 10) {
      if (lat % 30 === 0) continue
      L.polyline([[lat, -180], [lat, 180]], {
        renderer: graticuleRenderer,
        color: '#192a3b', opacity: 0.55, weight: 0.6, dashArray: '1 5', interactive: false,
      }).addTo(minorGroup)
    }
    for (let lon = -165; lon <= 165; lon += 15) {
      if (lon % 60 === 0) continue
      L.polyline([[-85, lon], [85, lon]], {
        renderer: graticuleRenderer,
        color: '#192a3b', opacity: 0.5, weight: 0.6, dashArray: '1 5', interactive: false,
      }).addTo(minorGroup)
    }

    geography.current = L.geoJSON(baseAtlas.boundaries).addTo(instance)
    borderOverlay.current = L.geoJSON(baseAtlas.boundaries, {
      pane: 'borderPane',
      interactive: false,
      style: { fill: false, color: '#42617e', opacity: 0.9, weight: 0.72 },
    }).addTo(instance)
    highlightOverlay.current = L.geoJSON(undefined, {
      pane: 'highlightPane',
      interactive: false,
    }).addTo(instance)

    const labelsHost = document.createElement('div')
    labelsHost.className = 'map-labels-layer'
    labelsHost.setAttribute('aria-hidden', 'true')
    container.current.appendChild(labelsHost)
    labelContainer.current = labelsHost

    hoverTooltip.current = L.tooltip({ direction: 'top', offset: [0, -10], sticky: true })

    instance.fitBounds(worldBounds, { padding: [12, 10], animate: false })
    setZoomLevel(instance.getZoom())
    renderLabels()

    const clearPreset = () => {
      worldView.current = false
      setRegion('')
    }
    instance.on('dragstart boxzoomstart', clearPreset)

    let moveTimeout: number | undefined
    const handleViewChange = () => {
      const z = instance.getZoom()
      setZoomLevel(z)
      if (z >= 2.0) ensureDetailedAtlas()
      if (z >= 2.2) {
        if (!instance.hasLayer(minorGroup)) minorGroup.addTo(instance)
      } else if (instance.hasLayer(minorGroup)) {
        instance.removeLayer(minorGroup)
      }
      renderLabels()
    }
    instance.on('zoomend moveend resize viewreset', handleViewChange)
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
    instance.on('mousemove', (event: L.LeafletMouseEvent) => {
      updateTooltip(event.latlng, hoveredShape.current ?? undefined)
    })
    instance.on('mouseout movestart', () => {
      hoveredShape.current = null
      hoverTooltip.current?.remove()
    })
    instance.on('click', (event: L.LeafletMouseEvent) => {
      const state = lookupRef.current
      if (state.byCountry || !state.cellCounts.size) return
      const { lat, lng } = event.latlng
      const inside = lat >= state.bounds.south && lat <= state.bounds.north && lng >= state.bounds.west && lng <= state.bounds.east
      const s = cellOrigin(lat, -90, state.cellSize)
      const w = cellOrigin(lng, -180, state.cellSize)
      const cellCount = inside ? state.cellCounts.get(`${s}:${w}`) : undefined
      if (cellCount) {
        setInspected({ lat: s, lng: w, count: cellCount, size: state.cellSize })
      } else {
        setInspected(null)
      }
    })

    instance.attributionControl.setPrefix(false)
    instance.attributionControl.addAttribution('Natural Earth')
    const resize = new ResizeObserver(() => {
      instance.invalidateSize({ pan: false })
      if (worldView.current) instance.fitBounds(worldBounds, { padding: [12, 10], animate: false })
      renderLabels()
    })
    resize.observe(container.current)
    return () => {
      window.clearTimeout(moveTimeout)
      resize.disconnect()
      hoverTooltip.current?.remove()
      labelsHost.remove()
      instance.remove()
      map.current = null
    }
  }, [ensureDetailedAtlas, renderLabels, updateTooltip])

  // Swap vector layers smoothly when 1:50m atlas loads lazily.
  useEffect(() => {
    const geo = geography.current
    const border = borderOverlay.current
    if (!geo || !border) return
    geo.clearLayers()
    geo.addData(atlas.boundaries)
    border.clearLayers()
    border.addData(atlas.boundaries)
    renderLabels()
  }, [atlas, renderLabels])

  // Restyle interactive fills, persistent top borders, and active highlight.
  useEffect(() => {
    const geo = geography.current
    const border = borderOverlay.current
    const highlight = highlightOverlay.current
    if (!geo || !border || !highlight) return
    const selectedFeatures: BoundaryCollection['features'] = []
    const isDetailed = zoomLevel >= 2.2

    geo.eachLayer((item) => {
      const shape = item as L.Polygon & { feature: BoundaryCollection['features'][number] }
      const name = shape.feature.properties.name
      const { target, value } = countryForShape(name, countries, totals)
      const selected = Boolean(activeCountry && target?.country_code === activeCountry)
      if (selected) selectedFeatures.push(shape.feature)

      const fillColor = byCountry
        ? (value ? countryBands.find((band) => value <= band.max)!.color : '#172533')
        : selected ? '#1d4f66' : '#141f2b'
      const fillOpacity = byCountry ? (value ? 0.78 : 0.92) : 1
      shape.setStyle({ stroke: false, fillColor, fillOpacity })

      shape.off('click mouseover mouseout')
      const label = target ? `${target.country_name} (${target.country_code})` : name
      const total = byCountry ? (value ? ` · ${count(value)} records` : ' · No mapped total') : ''
      shape.getElement()?.setAttribute('aria-label', label + total)

      shape.on('mouseover', (event: L.LeafletMouseEvent) => {
        hoveredShape.current = name
        updateTooltip(event.latlng, name)
        if (!selected && target?.country_code) {
          highlight.clearLayers()
          if (selectedFeatures.length) {
            const selectedCollection: BoundaryCollection = { type: 'FeatureCollection', features: selectedFeatures }
            highlight.addData(selectedCollection)
            highlight.setStyle({ fill: false, color: '#48c0d8', weight: 1.8, opacity: 1 })
          }
          L.geoJSON(shape.feature, {
            pane: 'highlightPane',
            interactive: false,
            style: { fill: false, color: '#7ad6ea', weight: 1.5, opacity: 0.95 },
          }).eachLayer((l) => highlight.addLayer(l))
        }
      })
      shape.on('mouseout', () => {
        hoveredShape.current = null
        highlight.clearLayers()
        if (selectedFeatures.length) {
          const selectedCollection: BoundaryCollection = { type: 'FeatureCollection', features: selectedFeatures }
          highlight.addData(selectedCollection)
          highlight.setStyle({ fill: false, color: '#48c0d8', weight: 1.8, opacity: 1 })
        }
      })
      if (target?.country_code) {
        const code = target.country_code
        shape.on('click', (event: L.LeafletMouseEvent) => {
          const state = lookupRef.current
          if (!state.byCountry && state.cellCounts.size > 0) {
            const { lat, lng } = event.latlng
            const inside = lat >= state.bounds.south && lat <= state.bounds.north && lng >= state.bounds.west && lng <= state.bounds.east
            const s = cellOrigin(lat, -90, state.cellSize)
            const w = cellOrigin(lng, -180, state.cellSize)
            const cellCount = inside ? state.cellCounts.get(`${s}:${w}`) : undefined
            if (cellCount) {
              setInspected({ lat: s, lng: w, count: cellCount, size: state.cellSize, countryLabel: target.country_name, countryCode: code })
            }
          }
          onCountry(code)
        })
      }
    })

    border.setStyle({
      fill: false,
      color: byCountry ? '#5a7d9d' : isDetailed ? '#4b6d8c' : '#3d5a76',
      opacity: byCountry ? 0.85 : isDetailed ? 0.92 : 0.82,
      weight: isDetailed ? 0.85 : 0.68,
    })

    highlight.clearLayers()
    if (selectedFeatures.length) {
      const selectedCollection: BoundaryCollection = { type: 'FeatureCollection', features: selectedFeatures }
      highlight.addData(selectedCollection)
      highlight.setStyle({ fill: false, color: '#48c0d8', weight: 1.8, opacity: 1 })
    }
    renderLabels()
  }, [atlas, countries, totals, byCountry, activeCountry, onCountry, zoomLevel, renderLabels, updateTooltip])

  // Render translucent activity grid cells between land polygons and crisp top borders.
  useEffect(() => {
    const instance = map.current
    if (!instance || byCountry || !data?.cells.length) return
    const size = data.cell_degrees
    const pane = instance.getPane('eventCells')!
    const canvas = L.DomUtil.create('canvas', 'leaflet-layer', pane)
    canvas.setAttribute('aria-hidden', 'true')
    const context = canvas.getContext('2d')
    const renderedCells = data.cells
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
      context.setTransform(ratio, 0, 0, ratio, 0, 0)
      context.clearRect(0, 0, width, height)
      for (const cell of renderedCells) {
        const topLeft = instance.latLngToContainerPoint([
          Math.min(cell.grid_south + size, bounds.north), Math.max(cell.grid_west, bounds.west),
        ])
        const bottomRight = instance.latLngToContainerPoint([
          Math.max(cell.grid_south, bounds.south), Math.min(cell.grid_west + size, bounds.east),
        ])
        if (bottomRight.x < 0 || bottomRight.y < 0 || topLeft.x > width || topLeft.y > height) continue
        const band = bands.find(({ max }) => cell.count <= max)!
        const cellWidth = Math.max(1.2, bottomRight.x - topLeft.x - 0.5)
        const cellHeight = Math.max(1.2, bottomRight.y - topLeft.y - 0.5)
        context.fillStyle = band.color
        context.globalAlpha = band.opacity
        context.fillRect(topLeft.x, topLeft.y, cellWidth, cellHeight)
        if (cellWidth >= 6 && cellHeight >= 6) {
          context.globalAlpha = 0.28
          context.strokeStyle = '#070c12'
          context.lineWidth = 0.6
          context.strokeRect(topLeft.x, topLeft.y, cellWidth, cellHeight)
        }
      }
    }

    function scheduleDraw() {
      cancelAnimationFrame(frame)
      frame = requestAnimationFrame(draw)
    }

    scheduleDraw()
    instance.on('move zoom resize viewreset', scheduleDraw)
    return () => {
      cancelAnimationFrame(frame)
      instance.off('move zoom resize viewreset', scheduleDraw)
      canvas.remove()
    }
  }, [bounds, data, byCountry])

  function returnToWorld() {
    worldView.current = true
    setRegion('global')
    setInspected(null)
    map.current?.fitBounds(worldBounds, { padding: [12, 10], animate: false })
  }

  function focusRegion(id: string, targetBounds: L.LatLngBoundsExpression) {
    setRegion(id)
    setInspected(null)
    if (id === 'global') {
      worldView.current = true
      map.current?.fitBounds(worldBounds, { padding: [12, 10], animate: false })
      return
    }
    worldView.current = false
    ensureDetailedAtlas()
    map.current?.fitBounds(targetBounds, { padding: [10, 10], animate: false })
  }

  function zoom(direction: 1 | -1) {
    worldView.current = false
    setRegion('')
    if (direction === 1) map.current?.zoomIn()
    else map.current?.zoomOut()
  }

  return (
    <>
      <div className="map-toolbar">
        <div className="region-switch" role="group" aria-label="Zoom map to region">
          <span className="region-label" aria-hidden="true">Zoom to</span>
          {regions.map(({ id, label, bounds: targetBounds }) => (
            <button type="button" key={id} aria-pressed={region === id}
              onClick={() => focusRegion(id, targetBounds)}>{label}</button>
          ))}
        </div>
        <div className="map-layer-switch" role="group" aria-label="Map layer">
          <button type="button" aria-pressed={!byCountry} onClick={() => { setByCountry(false); setInspected(null) }}>Grid</button>
          <button type="button" aria-pressed={byCountry} onClick={() => { setByCountry(true); setInspected(null) }}>Countries</button>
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
      {inspected && !byCountry && (
        <div className="map-selection-bar" role="status">
          <span>
            <strong>{count(inspected.count)} records</strong> in {inspected.size}° cell ({escapeCoord(inspected.lat, 'lat')}, {escapeCoord(inspected.lng, 'lon')})
            {inspected.countryLabel && ` · ${inspected.countryLabel} (${inspected.countryCode})`}
          </span>
          <button type="button" aria-label="Dismiss cell readout" onClick={() => setInspected(null)}>
            <X size={13} aria-hidden="true" />
          </button>
        </div>
      )}
      <div className="map-footer">
        <div className="map-legend" aria-label="Event count legend">
          <span>Records per {byCountry ? 'country' : 'cell'}</span>
          {(byCountry ? countryBands : bands).map(({ color, label }) => <span key={label}><i style={{ background: color }} />{label}</span>)}
        </div>
        {byCountry ? (
          <span>All records by country (incl. unlocated) · gray = no mapped total
            {truncated && ' · top 250 codes'}{atlas.detail === '50m' ? ' · 1:50m boundaries' : ''}</span>
        ) : (
          <span>
            {data ? `${count(data.viewport_events)} in view${geolocated !== undefined ? ` of ${count(geolocated)} geolocated` : ''} · ${data.cell_degrees}° grid` : 'Geolocated records only'}
            {atlas.detail === '50m' ? ' · 1:50m boundaries' : atlasFailed ? ' · standard boundaries' : ''}
          </span>
        )}
      </div>
      <MapDataList data={data} totals={totals} mappedCodes={mappedCodes} truncated={truncated} onCountry={onCountry} />
    </>
  )
}
