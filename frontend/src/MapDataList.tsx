import { useEffect, useMemo, useState } from 'react'
import type { FormEvent } from 'react'
import type { Country, MapData } from './api'
import { count } from './format'
import './map-list.css'

const PAGE = 20

type Props = {
  data?: MapData
  countries: Country[]
  totals?: Country[]
  activeCountry: string
  mappedCodes: Set<string>
  truncated?: boolean
  resetKey: number
  onCountry: (code: string) => void
  onInspectCell?: (gridSouth: number, gridWest: number, count: number) => void
}

function coordinate(value: number, axis: 'lat' | 'lon') {
  const hemisphere = axis === 'lat' ? (value >= 0 ? 'N' : 'S') : value > 0 ? 'E' : value < 0 ? 'W' : ''
  return `${Math.abs(value).toFixed(1)}°${hemisphere}`
}

function matchesTerm(row: Country, needle: string) {
  if (!needle) return true
  const name = row.country_name.toLowerCase()
  const code = (row.country_code ?? '').toLowerCase()
  return name.includes(needle) || code === needle || (needle.length >= 2 && code.startsWith(needle))
}

export function MapDataList({
  data, countries, totals, activeCountry, mappedCodes, truncated, resetKey, onCountry, onInspectCell,
}: Props) {
  const [open, setOpen] = useState(false)
  const [cellsOpen, setCellsOpen] = useState(false)
  const [scopeMode, setScopeMode] = useState<'totals' | 'catalog'>('totals')
  const [term, setTerm] = useState('')
  const [limit, setLimit] = useState(PAGE)

  useEffect(() => {
    setTerm('')
    setLimit(PAGE)
    setScopeMode('totals')
  }, [resetKey])

  const needle = term.trim().toLowerCase()

  const scopedMatches = useMemo(() => {
    if (!open) return []
    return (totals ?? [])
      .filter((row) => matchesTerm(row, needle))
      .sort((a, b) => b.count - a.count || a.country_name.localeCompare(b.country_name))
  }, [open, totals, needle])

  const totalByCode = useMemo(() => {
    const map = new Map<string, number>()
    for (const row of totals ?? []) {
      if (row.country_code) map.set(row.country_code, row.count)
    }
    return map
  }, [totals])

  const catalogMatches = useMemo(() => {
    if (!open) return []
    return countries
      .filter((row) => row.country_code && matchesTerm(row, needle))
      .map((row) => ({ ...row, count: totalByCode.get(row.country_code!) ?? 0 }))
      .sort((a, b) => {
        const aExact = needle && (a.country_code?.toLowerCase() === needle || a.country_name.toLowerCase() === needle) ? 1 : 0
        const bExact = needle && (b.country_code?.toLowerCase() === needle || b.country_name.toLowerCase() === needle) ? 1 : 0
        return bExact - aExact || b.count - a.count || a.country_name.localeCompare(b.country_name)
      })
  }, [open, countries, totalByCode, needle])

  // Never trap a reader inside a 1-row scoped list when they type another country name.
  const autoSwitched = scopeMode === 'totals' && Boolean(needle) && scopedMatches.length === 0 && catalogMatches.length > 0
  const effectiveMode = autoSwitched ? 'catalog' : scopeMode
  const rows = effectiveMode === 'catalog' ? catalogMatches : scopedMatches
  const totalCount = effectiveMode === 'catalog' ? countries.filter((row) => row.country_code).length : (totals?.length ?? 0)

  const cells = useMemo(() => (cellsOpen ? (data?.cells ?? []).slice().sort((a, b) => b.count - a.count) : []), [cellsOpen, data])

  function submitSearch(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const exact = rows.find((row) => row.country_code && (
      row.country_code.toLowerCase() === needle || row.country_name.toLowerCase() === needle
    ))
    const target = exact ?? (rows.length === 1 ? rows[0] : undefined)
    if (target?.country_code) {
      onCountry(target.country_code)
    }
  }

  return (
    <details className="map-data-list" open={open} onToggle={(event) => setOpen((event.target as HTMLDetailsElement).open)}>
      <summary>Data behind the map</summary>
      {open && (
        <>
          <div className="map-list-search">
            <div className="map-list-scope" role="group" aria-label="Country list scope">
              <button type="button" aria-pressed={effectiveMode === 'totals'}
                onClick={() => setScopeMode('totals')}>
                In current filter{totals ? ` (${count(totals.length)})` : ''}
              </button>
              <button type="button" aria-pressed={effectiveMode === 'catalog'}
                onClick={() => setScopeMode('catalog')}>
                All countries ({count(countries.filter((row) => row.country_code).length)})
              </button>
            </div>
            <form className="map-list-form" onSubmit={submitSearch}>
              <label>
                <span className="sr-only">Find a country by name or code</span>
                <input type="search" value={term} placeholder="Find country or code…" aria-describedby="map-list-status"
                  onChange={(event) => { setTerm(event.target.value); setLimit(PAGE) }} />
              </label>
              <button type="submit" className="map-list-go" disabled={!needle || rows.length === 0}>Select</button>
              {term && (
                <button type="button" className="map-list-clear" onClick={() => setTerm('')}>Clear</button>
              )}
            </form>
            <p id="map-list-status" role="status">
              {effectiveMode === 'totals' && !totals ? 'Country totals unavailable.'
                : rows.length > 0 ? (
                  <>
                    {count(rows.length)} of {count(totalCount)}{' '}
                    {effectiveMode === 'catalog' ? 'catalog countries' : 'filtered country totals'}
                    {autoSwitched && activeCountry && ' · Showing all countries because current filter only includes the selected country'}
                  </>
                )
                : needle ? `No country matches “${term}”.` : 'No country records in this selection.'}
              {truncated && (effectiveMode === 'totals'
                ? ' Top 250 country codes only; switch to All countries to search every code.'
                : ' Totals shown are from the top 250 codes in the current filter; “—” means not in that list.')}
            </p>
          </div>
          {rows.length > 0 && (
            <ul className="map-list-rows">
              {rows.map((row) => {
                const key = row.country_code ?? `name:${row.country_name}`
                const shape = row.country_code ? (mappedCodes.has(row.country_code) ? 'on map' : 'no shape') : 'no code'
                const selected = Boolean(activeCountry && row.country_code === activeCountry)
                return (
                  <li key={key} data-shape={shape} data-selected={selected || undefined}>
                    {row.country_code ? (
                      <button type="button" aria-pressed={selected} onClick={() => onCountry(row.country_code!)}>
                        {row.country_name} <span className="map-list-code">({row.country_code})</span>
                      </button>
                    ) : <span className="map-list-plain">{row.country_name}</span>}
                    <b>{effectiveMode === 'catalog' && !totalByCode.has(row.country_code ?? '') ? (activeCountry ? 'Switch' : '—') : count(row.count)}</b>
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
                  {data && cells.length > 0 && ` · ${count(cells.length)} cells hold records`}
                  {onInspectCell && cells.length > 0 && ' · Select a cell to inspect its records.'}
                </p>
                {cells.length > 0 ? (
                  <>
                    <table className="map-list-cells-table">
                      <caption>Cell corner coordinates and record counts, highest first</caption>
                      <thead>
                        <tr><th scope="col">South</th><th scope="col">West</th><th scope="col">Records</th>
                          {onInspectCell && <th scope="col">Details</th>}</tr>
                      </thead>
                      <tbody>
                        {cells.slice(0, limit).map((cell) => (
                          <tr key={`${cell.grid_south}:${cell.grid_west}`}>
                            <td>{coordinate(cell.grid_south, 'lat')}</td>
                            <td>{coordinate(cell.grid_west, 'lon')}</td>
                            <td>{count(cell.count)}</td>
                            {onInspectCell && (
                              <td>
                                <button type="button" className="map-list-inspect"
                                  onClick={() => onInspectCell(cell.grid_south, cell.grid_west, cell.count)}>
                                  Inspect
                                </button>
                              </td>
                            )}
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
