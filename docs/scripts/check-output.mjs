import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

const dist = new URL('../.vitepress/dist/', import.meta.url);
const origin = 'https://owlagent-docs.owlfoundry.org';
const read = (file) => readFile(new URL(file, dist), 'utf8');
const sitemap = await read('sitemap.xml');
const robots = await read('robots.txt');
assert.match(robots, /^Allow: \/$/m);
assert.ok(robots.split(/\r?\n/).includes(`Sitemap: ${origin}/sitemap.xml`));

function attributes(markup, name) {
  return [...markup.matchAll(new RegExp(`<${name}\\b[^>]*>`, 'g'))].map(([tag]) =>
    Object.fromEntries([...tag.matchAll(/([\w:-]+)="([^"]*)"/g)].map(([, key, value]) => [key, value])),
  );
}

function checkAlternates(links, expected, context) {
  const alternates = links.filter(({ rel }) => rel === 'alternate');
  assert.deepEqual(
    alternates.map(({ hreflang, href }) => [hreflang, href]).sort(),
    Object.entries(expected).sort(),
    `Incorrect hreflang links in ${context}`,
  );
}

const urls = new Set();
for (const [, entry] of sitemap.matchAll(/<url>([\s\S]*?)<\/url>/g)) {
  const canonical = entry.match(/<loc>([^<>]+)<\/loc>/)?.[1];
  assert.ok(canonical?.startsWith(`${origin}/`), `Invalid sitemap URL: ${canonical}`);
  assert.ok(!urls.has(canonical), `Duplicate sitemap entry: ${canonical}`);
  urls.add(canonical);
  assert.match(entry, /<lastmod>[^<>]+<\/lastmod>/, `Missing lastmod for ${canonical}`);

  const route = new URL(canonical).pathname.slice(1);
  const englishRoute = route.replace(/^zh\//, '');
  const english = `${origin}/${englishRoute}`;
  const chinese = `${origin}/zh/${englishRoute}`;
  const alternates = { 'en-US': english, 'zh-CN': chinese, 'x-default': english };
  checkAlternates(attributes(entry, 'xhtml:link'), alternates, `sitemap entry for ${canonical}`);

  const html = await read(`${route}${route === '' || route.endsWith('/') ? 'index.html' : '.html'}`);
  assert.match(html, route.startsWith('zh/') ? /<html lang="zh-CN"/ : /<html lang="en-US"/);
  const head = html.match(/<head>([\s\S]*?)<\/head>/)?.[1];
  assert.ok(head, `Missing HTML head for ${canonical}`);
  const links = attributes(head, 'link');
  assert.deepEqual(
    links.filter(({ rel }) => rel === 'canonical').map(({ href }) => href),
    [canonical],
    `Incorrect HTML canonical link for ${canonical}`,
  );
  checkAlternates(links, alternates, `HTML for ${canonical}`);

  const meta = attributes(head, 'meta');
  const openGraph = {
    'og:site_name': 'OwlAgent',
    'og:type': englishRoute ? 'article' : 'website',
    'og:title': head.match(/<title>([^<>]+)<\/title>/)?.[1],
    'og:description': meta.find(({ name }) => name === 'description')?.content,
    'og:url': canonical,
  };
  for (const [property, expected] of Object.entries(openGraph)) {
    assert.ok(expected, `Missing page metadata for ${property} on ${canonical}`);
    assert.deepEqual(
      meta.filter((tag) => tag.property === property).map(({ content }) => content),
      [expected],
      `Incorrect ${property} for ${canonical}`,
    );
  }
}
for (const locale of ['', 'zh/']) {
  for (const page of ['', 'guide/getting-started', 'guide/architecture']) {
    const url = `${origin}/${locale}${page}`;
    assert.ok(urls.has(url), `Missing sitemap entry for ${url}`);
  }
}
const notFound = await read('404.html');
assert.doesNotMatch(notFound, /<link\b[^>]*\brel="canonical"|<link\b[^>]*\bhreflang=|<meta\b[^>]*\bproperty="og:/);
console.log('Verified bilingual HTML metadata, production sitemap, and robots.txt');
