import type { Country } from './api'

const aliases: Record<string, string> = {
  'United States of America': 'United States',
  'Dem. Rep. Congo': 'Democratic Republic of the Congo',
  'Congo': 'Republic of the Congo',
  'Central African Rep.': 'Central African Republic',
  'Dominican Rep.': 'Dominican Republic',
  'S. Sudan': 'South Sudan',
  'Eq. Guinea': 'Equatorial Guinea',
  'Solomon Is.': 'Solomon Islands',
  'Bosnia and Herz.': 'Bosnia-Herzegovina',
  'Czechia': 'Czech Republic',
  'W. Sahara': 'Western Sahara',
  'Bahamas': 'Bahamas, The',
  'Timor-Leste': 'East Timor',
  "Côte d'Ivoire": 'Cote dIvoire',
  'eSwatini': 'Swaziland',
  'Falkland Is.': 'Falkland Islands Islas Malvinas',
  'Fr. S. Antarctic Lands': 'French Southern and Antarctic Lands',
}

// The catalogue can include historical codes and aliases. Never sum unrelated
// rows into a polygon or color it using the unfiltered country selector.
export function countryForShape(name: string, countries: Country[], totals?: Country[]) {
  const candidates = countries.filter(row => row.country_name === (aliases[name] ?? name) && row.country_code)
  const target = name === 'Eq. Guinea' ? candidates.find(row => row.country_code === 'EK')
    : candidates.length === 1 ? candidates[0] : undefined
  const value = target && totals?.find(row => row.country_code === target.country_code)?.count
  return { target, value }
}

export const countryBands = [
  { max: 9, color: '#2d6d8c', label: '1–9' },
  { max: 99, color: '#3e9ab8', label: '10–99' },
  { max: 999, color: '#58c4d9', label: '100–999' },
  { max: 4999, color: '#e0a94c', label: '1k–4,999' },
  { max: Infinity, color: '#df5c53', label: '5k+' },
]
