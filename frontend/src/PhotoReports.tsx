import { ArrowUpRight } from 'lucide-react'
import magadi from './photos/magadi.jpg'
import cyclones from './photos/cyclones.jpg'
import himalayas from './photos/himalayas.jpg'

const reports = [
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

export function PhotoReports() {
  return <section className="photo-reports" aria-labelledby="photo-title">
    <div className="photo-reports-head">
      <div>
        <span className="panel-tag">Separate imagery stream</span>
        <h2 id="photo-title">Earth Observation Imagery</h2>
      </div>
      <p>Selected NASA Earth Observatory captures · Independent of filtered GDELT records</p>
    </div>
    <div>{reports.map(report => <article key={report.path}>
      <img src={report.image} alt={report.alt} width="640" height="427" loading="lazy"
        onError={event => { event.currentTarget.hidden = true }} />
      <span className="photo-meta">{report.place} · {report.date}</span>
      <h3><a href={'https://science.nasa.gov/earth/earth-observatory/' + report.path + '/'} target="_blank" rel="noopener noreferrer">
        {report.title} <ArrowUpRight size={16} aria-hidden="true" /><span className="sr-only"> (opens in a new tab)</span>
      </a></h3>
      <small>{report.credit}</small>
    </article>)}</div>
  </section>
}
