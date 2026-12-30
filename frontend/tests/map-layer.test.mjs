import assert from 'node:assert/strict'
import test from 'node:test'
import { countryForShape } from '../src/mapLayer.ts'

const countries = [
  { country_code: 'US', country_name: 'United States', count: 40000 },
  { country_code: 'EK', country_name: 'Equatorial Guinea', count: 50 },
  { country_code: 'GV', country_name: 'Equatorial Guinea', count: 50 },
]

test('only selected analytics rows can color a polygon', () => {
  const name = 'United States of America'
  assert.equal(countryForShape(name, countries).value, undefined)
  assert.equal(countryForShape(name, countries, []).value, undefined)
  assert.equal(countryForShape(name, countries, [{ ...countries[0], count: 8 }]).value, 8)
  assert.equal(countryForShape('Unknown', countries, countries).target, undefined)
})

test('a duplicated label cannot assign a different country’s records', () => {
  assert.equal(countryForShape('Eq. Guinea', countries, [countries[2]]).value, undefined)
  assert.equal(countryForShape('Eq. Guinea', countries, countries).target.country_code, 'EK')
  assert.equal(countryForShape('Guinea', countries, countries).target, undefined)
})
