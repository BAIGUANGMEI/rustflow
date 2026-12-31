import fs from 'node:fs';
import path from 'node:path';

const chunkName = /^chunk-[A-Za-z0-9_-]+-[A-Za-z0-9_-]{12}\.js$/;

function readFile(file) {
  const stat = fs.lstatSync(file);
  if (!stat.isFile() || !stat.size) throw new Error('Expected nonempty regular file: ' + file);
  return fs.readFileSync(file);
}

function findChunks(manifest) {
  const chunks = new Set();
  const seen = new Set();
  function visit(key) {
    if (seen.has(key)) return;
    if (!Object.hasOwn(manifest, key)) throw new Error('Missing manifest entry: ' + key);
    seen.add(key);
    const { file, imports = [], dynamicImports = [] } = manifest[key];
    if (key !== 'index.html') {
      if (!file.startsWith('assets/') || !chunkName.test(file.slice(7))) {
        throw new Error('Unexpected JS chunk: ' + file);
      }
      chunks.add(file.slice(7));
    }
    for (const dep of [...imports, ...dynamicImports]) visit(dep);
  }
  if (manifest['index.html']?.file !== 'assets/app.js' ||
      manifest['style.css']?.file !== 'assets/app.css') {
    throw new Error('Missing embedded UI entry files');
  }
  visit('index.html');
  return [...chunks].sort();
}

// Validate the entire graph before touching the embedded UI. The previous list
// owns only generated chunks; docs.html and other files never participate.
export function syncEmbedded(dist, target) {
  const manifest = JSON.parse(readFile(path.join(dist, '.vite', 'manifest.json')));
  const chunks = findChunks(manifest);
  const assets = path.join(dist, 'assets');
  const expected = new Set(['app.js', 'app.css', ...chunks]);
  for (const name of fs.readdirSync(assets)) {
    if (!expected.has(name)) throw new Error('Unexpected build artifact: ' + name);
  }
  const files = new Map([['index.html', readFile(path.join(dist, 'index.html'))]]);
  for (const name of expected) files.set(name, readFile(path.join(assets, name)));

  const list = path.join(target, 'chunks.txt');
  const previous = fs.existsSync(list)
    ? fs.readFileSync(list, 'utf8').split(/\r?\n/).filter(Boolean)
    : [];
  for (const name of previous) {
    if (!chunkName.test(name)) throw new Error('Invalid previous chunk: ' + name);
  }
  files.set('chunks.txt', Buffer.from(chunks.map((name) => name + '\n').join('')));
  fs.mkdirSync(target, { recursive: true });
  for (const name of files.keys()) {
    const dest = path.join(target, name);
    const stat = fs.lstatSync(dest, { throwIfNoEntry: false });
    if (stat && !stat.isFile()) throw new Error('Invalid destination: ' + dest);
  }
  for (const [name, data] of files) {
    const dest = path.join(target, name);
    if (!fs.existsSync(dest) || !fs.readFileSync(dest).equals(data)) fs.writeFileSync(dest, data);
  }
  for (const name of previous) {
    if (!expected.has(name)) fs.rmSync(path.join(target, name), { force: true });
  }
  return chunks;
}
