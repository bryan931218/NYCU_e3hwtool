import { resolve } from 'node:path';
import { build } from 'esbuild';
import { readFile, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';

const root = fileURLToPath(new URL('./assignments/static/', import.meta.url));
const options = { absWorkingDir: root, bundle: true, minify: true, target: 'es2022' };
// Keep optional features lazy and resolve them beside the original entry point.
const js = 'js/workbench/instant.js';
await build({
  ...options, entryPoints: ['js/workbench/index.js'], outfile: js, format: 'esm',
  plugins: [{ name: 'lazy', setup(builder) {
    builder.onResolve({filter: /.*/}, args => {
      if (args.kind !== 'dynamic-import') return;
      if (args.resolveDir !== resolve(root, 'js/workbench')) {
        throw new Error('Check lazy module path in ' + args.importer);
      }
      return {path: args.path, external: true};
    });
  }}],
});

// A separate entry per destination lets each page start without waiting for
// several rounds of nested imports. Keep the normal development modules.
await build({
  ...options, format: 'esm', outdir: 'js', entryNames: 'instant-[name]',
  entryPoints: ['js/course-files.js', 'js/course-announcements.js', 'js/timetable.js', 'js/course-hub.js'],
});

// Keep cascade order in sync with the unbundled template, including navigation.
const css = 'css/instant.css';
const template = await readFile(root + '../templates/web.html', 'utf8');
const nav = await readFile(root + '../templates/components/nav-assets.html', 'utf8');
const head = template.split('</head>')[0].replace("{% include 'assignments/components/nav-assets.html' %}", nav);
const pageStyles = [...head.matchAll(/filename='assignments\/(css\/[\w-]+\.css)'/g)]
  .map(match => match[1]).filter(file => file !== css);
const styles = [
  ...['page-transitions', 'tokens', 'components'].map(name => '../../shared/static/css/' + name + '.css'),
  ...pageStyles,
];
if (!styles.includes('css/workbench.css') || !styles.includes('css/workspace-nav.css')) {
  throw new Error('Missing workbench styles');
}
await build({
  ...options, outfile: css, external: ['/assets/*', '../vendor/*'],
  stdin: {loader: 'css', resolveDir: root, contents: styles.map(file => '@import "./' + file + '";').join('\n')},
});
for (const file of [js, css]) {
  const bytes = await readFile(root + file);
  await writeFile(root + file + '.gz', gzipSync(bytes, {level: 9}));
}
