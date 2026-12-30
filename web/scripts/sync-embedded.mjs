import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const webDir = path.resolve(__dirname, '..');
const distDir = path.join(webDir, 'dist');
const distAssetsDir = path.join(distDir, 'assets');
const targetDir = path.resolve(webDir, '..', 'crates', 'rustflow-server', 'src', 'ui');

const requiredFiles = [
  { src: path.join(distDir, 'index.html'), dst: path.join(targetDir, 'index.html') },
  { src: path.join(distAssetsDir, 'app.css'), dst: path.join(targetDir, 'app.css') },
  { src: path.join(distAssetsDir, 'app.js'), dst: path.join(targetDir, 'app.js') },
];

for (const { src } of requiredFiles) {
  if (!fs.existsSync(src)) {
    throw new Error(`Missing expected build artifact: ${src}`);
  }
  const stat = fs.statSync(src);
  if (stat.size === 0) {
    throw new Error(`Build artifact is empty: ${src}`);
  }
}

const allowedAssets = new Set(['app.css', 'app.js']);
const actualAssets = fs.readdirSync(distAssetsDir);
const unexpected = actualAssets.filter((name) => !allowedAssets.has(name));
if (unexpected.length > 0) {
  throw new Error(
    `Unexpected extra files in dist/assets (cannot be served by static embedded routes): ${unexpected.join(', ')}`
  );
}

fs.mkdirSync(targetDir, { recursive: true });
for (const { src, dst } of requiredFiles) {
  fs.copyFileSync(src, dst);
}

const sizes = requiredFiles.map(({ dst }) => `${path.basename(dst)}=${(fs.statSync(dst).size / 1024).toFixed(1)}KB`);
console.log(`Synced embedded UI artifacts to ${targetDir}: ${sizes.join(', ')}`);
