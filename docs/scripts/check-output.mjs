import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

const dist = new URL('../.vitepress/dist/', import.meta.url);
const origin = 'https://owlagent-docs.owlfoundry.org';
const read = (file) => readFile(new URL(file, dist), 'utf8');
const sitemap = await read('sitemap.xml');
const robots = await read('robots.txt');
assert.match(robots, /^Allow: \/$/m);
assert.ok(robots.split(/\r?\n/).includes(`Sitemap: ${origin}/sitemap.xml`));
const urls = [...sitemap.matchAll(/<loc>([^<>]+)<\/loc>/g)].map((match) => match[1]);
assert.ok(urls.length >= 6, 'Sitemap must cover both documentation locales');
for (const locale of ['', 'zh/']) {
  for (const page of ['', 'guide/getting-started', 'guide/architecture']) {
    const route = `${locale}${page}`;
    assert.ok(urls.includes(`${origin}/${route}`), `Missing sitemap entry for /${route}`);
    const html = await read(`${route || ''}${page ? '.html' : 'index.html'}`);
    assert.match(html, locale ? /<html lang="zh-CN"/ : /<html lang="en-US"/);
  }
}
assert.ok(urls.every((url) => url.startsWith(`${origin}/`)), 'Sitemap lists a non-production URL');
console.log('Verified the bilingual HTML, production sitemap, and robots.txt');
