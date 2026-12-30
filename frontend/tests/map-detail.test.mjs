import assert from 'node:assert/strict'
import test from 'node:test'
import { labelAnchor, placeLabels } from '../src/mapLabels.ts'
import { countryForShape } from '../src/mapLayer.ts'

test('country anchors stay on land and clear holes', () => {
  const square = (a, b) => [[a,a],[a,b],[b,b],[b,a],[a,a]]
  const point = labelAnchor([[square(0, 10), square(3, 7)], [square(20, 21)]])
  assert.ok(point.lon > 0 && point.lon < 3)
  assert.equal(point.lat, 5)
})

test('labels respect priority, viewport and controls', () => {
  const item = { x: 100, y: 60, width: 60, text: 'Cuba', selected: true }
  assert.deepEqual(placeLabels([item, {...item, x: 129}, {...item, y: 0}, {...item, x: 270}], 320, 250), [item])
})

test('both atlases resolve corrected codes without conflating distinct territories', () => {
  const countries = [['Guinea','GV'], ['Equatorial Guinea','EK'], ['Slovakia','LO'], ['Czech Republic','EZ'],
    ['West Bank','WE'], ['Gaza Strip','GZ'], ['Palau','PS'], ['Macau','MC'], ['Cape Verde','CV']]
    .map(([country_name, country_code], i) => ({country_name, country_code, count: i+1}))
  for (const [shape, code] of [['Guinea','GV'],['Eq. Guinea','EK'],['Slovakia','LO'],['Czechia','EZ'],
    ['Palestine',undefined],['Palau','PS'],['Macao','MC'],['Cabo Verde','CV']]) {
    assert.equal(countryForShape(shape, countries, countries).target?.country_code, code)
  }
})
