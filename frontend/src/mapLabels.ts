import type { Position } from 'geojson'

// Choose the longest interior chord near the middle of a polygon. A bounding
// box center can be offshore or in a neighboring country (especially islands).
export function labelAnchor(polygons: Position[][][]) {
  let best = { lat: 0, lon: 0, span: 0 }
  for (const rings of polygons) {
    const ys = rings[0].map(p => p[1])
    const bottom = Math.min(...ys)
    const height = Math.max(...ys) - bottom
    if (!height) continue
    for (const fraction of [.5, .35, .65]) {
      const lat = bottom + height * fraction
      const edges: number[] = []
      for (const ring of rings) {
        for (let i = 1; i < ring.length; i++) {
          const [x, y] = ring[i - 1]
          const [nextX, nextY] = ring[i]
          if ((y > lat) !== (nextY > lat)) edges.push(x + (lat - y) * (nextX - x) / (nextY - y))
        }
      }
      edges.sort((a, b) => a - b)
      for (let i = 1; i < edges.length; i += 2) {
        const width = edges[i] - edges[i - 1]
        const span = Math.min(width, height * 2)
        const lon = (edges[i] + edges[i - 1]) / 2
        if (span > best.span && Math.abs(lon) <= 180) best = { lat, lon, span }
      }
    }
  }
  return best
}

export type Label = { x: number; y: number; width: number; text: string; selected: boolean }

export function placeLabels(labels: Label[], width: number, height: number) {
  const placed: Label[] = []
  for (const label of labels) {
    const { x, y, width: w } = label
    if (x - w / 2 < 5 || x + w / 2 > width - 6 || y < 12 || y > height - 21) continue
    if (x + w / 2 > width - 60 && y < 162) continue
    if (placed.some(p => Math.abs(p.y - y) < 23 && Math.abs(p.x - x) < (w + p.width) / 2 + 15)) continue
    placed.push(label)
  }
  return placed
}
