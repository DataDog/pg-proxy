// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

import { existsSync } from 'node:fs';
import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { markdownToHtml } from 'satteri';

// Pages link to each other by Markdown file, such as `../pooling.md#limits`, so
// the links also work when the files are read on GitHub. The `markdownLinks`
// plugin rewrites each of those links to the page's site URL, relative to the
// linking page, so the site still works at any path prefix. The
// `markdownLinksCheck` integration fails the build on a link that would break
// in either place.
const contentDir = fileURLToPath(new URL('../content/docs/', import.meta.url));
const scheme = /^[a-z][a-z0-9+.-]*:/i;

// The site route of a Markdown file: `how-to/x.md` is `/how-to/x/`, and
// `reference/observability/index.md` is `/reference/observability/`.
function route(file) {
  const slug = path.relative(contentDir, file).split(path.sep).join('/')
    .replace(/\.mdx?$/, '').replace(/(^|\/)index$/, '');
  return slug ? `/${slug}/` : '/';
}

function rewrite(url, file) {
  if (!url || url.startsWith('#') || url.startsWith('//') || scheme.test(url)) return url;
  const where = `${path.relative(contentDir, file)}: link "${url}"`;
  const [, target, rest = ''] = url.match(/^([^?#]*)([?#].*)?$/);
  if (target.startsWith('/')) {
    throw new Error(`${where} is site-absolute. Link to the Markdown file with a relative path, such as ../pooling.md.`);
  }
  if (!/\.mdx?$/.test(target)) {
    if (path.posix.extname(target)) return url; // An asset, such as an image.
    throw new Error(`${where} is a site URL, which breaks on GitHub. Link to the Markdown file, such as ../pooling.md.`);
  }
  const resolved = path.resolve(path.dirname(file), decodeURIComponent(target));
  if (path.relative(contentDir, resolved).startsWith('..')) {
    throw new Error(`${where} leaves the documentation site. Use a full https://github.com/DataDog/pg-proxy/blob/main/... URL.`);
  }
  if (!existsSync(resolved)) throw new Error(`${where} points to a missing file.`);
  const relative = path.posix.relative(route(file), route(resolved));
  return `${relative ? `${relative}/` : './'}${rest}`;
}

// A Sätteri mdast plugin factory: Astro calls it once per document. Problems
// are passed to `report`; by default they abort rendering of the page.
export function markdownLinks({ fileURL }, report = (error) => { throw error; }) {
  if (!fileURL || fileURL.protocol !== 'file:') return null;
  const file = fileURLToPath(fileURL);
  if (path.relative(contentDir, file).startsWith('..')) return null;
  const update = (node, ctx) => {
    try {
      const url = rewrite(node.url, file);
      if (url !== node.url) ctx.setProperty(node, 'url', url);
    } catch (error) {
      report(error);
    }
  };
  return { name: 'pg-proxy-markdown-links', link: update, definition: update };
}

async function markdownFiles(dir) {
  const files = [];
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const name = path.join(dir, entry.name);
    if (entry.isDirectory()) files.push(...await markdownFiles(name));
    else if (entry.name.endsWith('.md')) files.push(name);
  }
  return files;
}

// Astro logs errors raised while rendering a page but still finishes the build,
// and skips pages it has cached. Check every page before building instead.
export function markdownLinksCheck() {
  return {
    name: 'pg-proxy-markdown-links-check',
    hooks: {
      'astro:build:start': async () => {
        const problems = [];
        for (const file of await markdownFiles(contentDir)) {
          const fileURL = pathToFileURL(file);
          const plugin = markdownLinks({ fileURL }, (error) => problems.push(error.message));
          markdownToHtml(await readFile(file, 'utf8'), { fileURL, mdastPlugins: [plugin] });
        }
        if (problems.length) throw new Error(`Broken documentation links:\n${problems.join('\n')}`);
      },
    },
  };
}
