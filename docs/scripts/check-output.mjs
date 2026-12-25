import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { glob, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import mermaid from 'mermaid';
import { createMarkdownRenderer } from 'vitepress';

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

const source = new URL('../', import.meta.url);
const markdown = await createMarkdownRenderer(fileURLToPath(source));
mermaid.initialize({ startOnLoad: false, securityLevel: 'strict' });

const pages = new Map();
let diagrams = 0;
for await (const relative of glob('**/*.md', {
  cwd: fileURLToPath(source),
  exclude: ['.vitepress', 'node_modules', 'public', 'scripts'],
})) {
  const file = relative.replaceAll('\\', '/');
  const route = '/' + file.replace(/(^|\/)index\.md$/, '$1').replace(/\.md$/, '');
  assert.ok(!pages.has(route), `Duplicate page route: ${route}`);
  pages.set(route, file);

  const tokens = markdown.parse(await readFile(new URL(file, source), 'utf8'), {});
  for (const token of tokens) {
    if (token.type !== 'fence' || token.info.trim().split(/\s+/, 1)[0] !== 'mermaid') continue;
    try {
      await mermaid.parse(token.content);
      diagrams++;
    } catch (cause) {
      throw new Error(`Invalid Mermaid diagram at ${file}:${token.map[0] + 1}`, { cause });
    }
  }
}
assert.ok(pages.size > 0, 'No documentation page sources found');
for (const route of pages.keys()) {
  const counterpart = route.startsWith('/zh/') ? route.slice(3) : `/zh${route}`;
  assert.ok(pages.has(counterpart), `Missing translated page ${counterpart} for ${route}`);
}

// VitePress obtains lastmod from history, which has no entry for new pages before their first commit.
const committed = new Set(execFileSync('git', ['ls-tree', '-rz', '--name-only', 'HEAD', '--', 'docs/'], {
  cwd: new URL('../', source), encoding: 'utf8',
}).split('\0'));
const built = new Map();
const urls = new Set();
for (const [, entry] of sitemap.matchAll(/<url>([\s\S]*?)<\/url>/g)) {
  const canonical = entry.match(/<loc>([^<>]+)<\/loc>/)?.[1];
  assert.ok(canonical?.startsWith(`${origin}/`), `Invalid sitemap URL: ${canonical}`);
  assert.ok(!urls.has(canonical), `Duplicate sitemap entry: ${canonical}`);
  urls.add(canonical);

  const pathname = new URL(canonical).pathname;
  assert.ok(pages.has(pathname), `Unexpected sitemap route: ${pathname}`);
  if (committed.has(`docs/${pages.get(pathname)}`)) {
    assert.match(entry, /<lastmod>[^<>]+<\/lastmod>/, `Missing lastmod for ${canonical}`);
  }
  const route = pathname.slice(1);
  const englishRoute = route.replace(/^zh\//, '');
  const english = `${origin}/${englishRoute}`;
  const chinese = `${origin}/zh/${englishRoute}`;
  const alternates = { 'en-US': english, 'zh-CN': chinese, 'x-default': english };
  checkAlternates(attributes(entry, 'xhtml:link'), alternates, `sitemap entry for ${canonical}`);

  const html = await read(`${route}${route === '' || route.endsWith('/') ? 'index.html' : '.html'}`);
  assert.match(html, route.startsWith('zh/') ? /<html lang="zh-CN"/ : /<html lang="en-US"/);
  built.set(pathname, html);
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
assert.deepEqual(urls, new Set([...pages.keys()].map((route) => new URL(route, origin).href)),
  'The sitemap must contain exactly the paired documentation pages');

const ids = new Map([...built].map(([route, html]) => [route, new Set(
  [...html.matchAll(/<[a-z][^>]*\sid="([^"]+)"/g)].map(([, id]) => id),
)]));
for (const [from, html] of built) {
  for (const { href } of attributes(html, 'a')) {
    if (href === undefined) continue;
    const target = new URL(href, new URL(from, origin));
    if (target.origin !== origin) continue;
    const route = decodeURIComponent(target.pathname)
      .replace(/(^|\/)index\.html$/, '$1').replace(/\.html$/, '');
    assert.ok(built.has(route), `Broken internal link on ${from}: ${href}`);
    if (target.hash) {
      assert.ok(ids.get(route).has(decodeURIComponent(target.hash.slice(1))),
        `Broken anchor on ${from}: ${href}`);
    }
  }
}
const notFound = await read('404.html');
assert.doesNotMatch(notFound, /<link\b[^>]*\brel="canonical"|<link\b[^>]*\bhreflang=|<meta\b[^>]*\bproperty="og:/);
console.log(`Verified ${pages.size} bilingual pages, internal links and anchors, ${diagrams} Mermaid diagrams, sitemap, and robots.txt`);
