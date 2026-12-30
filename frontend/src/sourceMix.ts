// Each distinct link has one vote, regardless of how many events it produced.
export function sourceMix(links: readonly { url: string; domain: string }[]) {
  const hosts = new Map<string, number>()
  const urls = new Set<string>()
  for (const article of links) {
    const url = article.url.trim()
    const host = article.domain.toLowerCase().replace(/^www\./, '')
    if (!host || !url || urls.has(url)) continue
    urls.add(url)
    hosts.set(host, (hosts.get(host) ?? 0) + 1)
  }
  const n = urls.size
  const ranked = [...hosts].sort(([a, x], [b, y]) => y - x || a.localeCompare(b))
  const squares = ranked.reduce((sum, [, value]) => sum + value * value, 0)
  return { n, ranked, effective: n >= 20 ? n * n / squares : null }
}
