import { useMemo, useState } from 'react'
import type { Country, MapData } from './api'
import { count } from './format'
import './map-list.css'

const PAGE = 20

type Props = {
  data?: MapData
  totals?: Country[]
  mappedCodes: Set<string>
  truncated?: boolean
  onCountry: (code: string) => void
}

function coordinate(value: number, axis: 'lat' | 'lon') {
  const hemisphere = axis === 'lat' ? (value >= 0 ? 'N' : 'S') : value > 0 ? 'E' : value < 0 ? 'W' : ''
  return `${Math.abs(value).toFixed(1)}°${hemisphere}`
}

export function MapDataList({ data, totals, mappedCodes, truncated, onCountry }: Props) {
  const [open, setOpen] = useState(false)
  const [cellsOpen, setCellsOpen] = useState(false)
  const [term, setTerm] = useState('')
  const [limit, setLimit] = useState(PAGE)

  // Sorting and row building only happen once a disclosure is open.
  const rows = useMemo(() => {
    if (!open) return []
    const needle = term.trim().toLowerCase()
    const matches = (totals ?? []).filter((row) => !needle
      || row.country_name.toLowerCase().includes(needle)
      || (row.country_code ?? '').toLowerCase() === needle)
    return matches.sort((a, b) => b.count - a.count || a.country_name.localeCompare(b.country_name))
  }, [open, totals, term])

  const cells = useMemo(() => (cellsOpen ? (data?.cells ?? []).slice().sort((a, b) => b.count - a.count) : []), [cellsOpen, data])

  return (
    <details className="map-data-list" open={open} onToggle={(event) => setOpen((event.target as HTMLDetailsElement).open)}>
      <summary>Data behind the map</summary>
      {open && (
        <>
          <div className="map-list-search">
            <label>
              <span>Find a country total</span>
              <input type="search" value={term} placeholder="Name or code" aria-describedby="map-list-status"
                onChange={(event) => { setTerm(event.target.value); setLimit(PAGE) }} />
            </label>
            <p id="map-list-status" role="status">
              {!totals ? 'Country totals unavailable.' : rows.length
                ? `${count(rows.length)} of ${count(totals.length)} country totals`
                : term ? `No country total matches “${term}”.` : 'No country records in this selection.'}
              {truncated && ' Top 250 country codes only; others may still have records.'}
            </p>
          </div>
          {rows.length > 0 && (
            <ul className="map-list-rows">
              {rows.map((row) => {
                const key = row.country_code ?? `name:${row.country_name}`
                const shape = row.country_code ? (mappedCodes.has(row.country_code) ? 'on map' : 'no shape') : 'no code'
                return (
                  <li key={key} data-shape={shape}>
                    {row.country_code
                      ? <button type="button" onClick={() => onCountry(row.country_code!)}>{row.country_name}</button>
                      : <span className="map-list-plain">{row.country_name}</span>}
                    <b>{count(row.count)}</b>
                    <em>{shape}</em>
                  </li>
                )
              })}
            </ul>
          )}

          <details className="map-list-cells" open={cellsOpen}
            onToggle={(event) => setCellsOpen((event.target as HTMLDetailsElement).open)}>
            <summary>Grid cells in view{data && ` · ${data.cell_degrees}° grid`}</summary>
            {cellsOpen && (
              <>
                <p className="map-list-cells-note">
                  {data ? `${count(data.viewport_events)} events in view` : 'Grid data unavailable.'}
                  {data && data.omitted_events > 0 && ` · ${count(data.omitted_events)} without coordinates are in no cell`}
                  {data && cells.length > 0 && ` · ${cells.length} cells hold records`}
                </p>
                {cells.length > 0 ? (
                  <>
                    <table className="map-list-cells-table">
                      <caption>Cell corner coordinates and record counts, highest first</caption>
                      <thead>
                        <tr><th scope="col">South</th><th scope="col">West</th><th scope="col">Records</th></tr>
                      </thead>
                      <tbody>
                        {cells.slice(0, limit).map((cell) => (
                          <tr key={`${cell.grid_south}:${cell.grid_west}`}>
                            <td>{coordinate(cell.grid_south, 'lat')}</td>
                            <td>{coordinate(cell.grid_west, 'lon')}</td>
                            <td>{count(cell.count)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                    {cells.length > limit && (
                      <button type="button" className="map-list-more" onClick={() => setLimit((value) => value + PAGE)}>
                        Load {Math.min(PAGE, cells.length - limit)} of {count(cells.length - limit)} more cells
                      </button>
                    )}
                  </>
                ) : <p className="map-list-cells-note">No grid cells in this view.</p>}
              </>
            )}
          </details>
        </>
      )}
    </details>
  )
}
