import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, beforeEach, expect, it } from 'vitest';
import { syncEmbedded } from './embedded-assets.mjs';

const lazy = 'chunk-View-XZ5kfRD8wsh_.js';
const shared = 'chunk-common-aS-B12de39B7.js';
let dir, dist, target, manifest;

function build() {
  fs.writeFileSync(path.join(dist, '.vite', 'manifest.json'), JSON.stringify(manifest));
  return syncEmbedded(dist, target);
}

beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'rustflow-embed-'));
  dist = path.join(dir, 'dist');
  target = path.join(dir, 'ui');
  fs.mkdirSync(path.join(dist, '.vite'), { recursive: true });
  fs.mkdirSync(path.join(dist, 'assets'));
  fs.mkdirSync(target);
  fs.writeFileSync(path.join(dist, 'index.html'), 'new');
  fs.writeFileSync(path.join(target, 'index.html'), 'old');
  fs.writeFileSync(path.join(target, 'docs.html'), 'docs');
  for (const name of ['app.js', 'app.css', shared, lazy]) {
    fs.writeFileSync(path.join(dist, 'assets', name), name);
  }
  manifest = {
    'index.html': { file: 'assets/app.js', dynamicImports: ['view'] },
    'style.css': { file: 'assets/app.css' },
    view: { file: 'assets/' + lazy, imports: ['common'] },
    common: { file: 'assets/' + shared, imports: ['index.html'] },
  };
});

afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));

it('syncs the transitive graph deterministically, retiring only previous chunks', () => {
  expect(build()).toEqual([lazy, shared]);
  expect(build()).toEqual([lazy, shared]);
  expect(fs.readFileSync(path.join(target, 'chunks.txt'), 'utf8')).toBe(lazy + '\n' + shared + '\n');
  fs.writeFileSync(path.join(target, 'local.js'), 'keep');
  delete manifest.view.imports;
  delete manifest.common;
  fs.unlinkSync(path.join(dist, 'assets', shared));
  expect(build()).toEqual([lazy]);
  expect(fs.existsSync(path.join(target, shared))).toBe(false);
  expect(fs.readFileSync(path.join(target, 'docs.html'), 'utf8')).toBe('docs');
  expect(fs.readFileSync(path.join(target, 'local.js'), 'utf8')).toBe('keep');
});

it.each(['asset', 'missing', 'empty', 'extra', 'unreachable', 'previous'])(
  'rejects invalid %s before replacing the last working build',
  (kind) => {
    if (kind === 'asset') manifest.view.file = 'assets/../docs.html';
    if (kind === 'missing') delete manifest.view;
    if (kind === 'empty') fs.writeFileSync(path.join(dist, 'assets', lazy), '');
    if (kind === 'extra') fs.writeFileSync(path.join(dist, 'assets', 'extra.txt'), 'extra');
    if (kind === 'unreachable') delete manifest.view.imports;
    if (kind === 'previous') fs.writeFileSync(path.join(target, 'chunks.txt'), '../docs.html\n');
    expect(build).toThrow();
    expect(fs.readFileSync(path.join(target, 'index.html'), 'utf8')).toBe('old');
    expect(fs.readFileSync(path.join(target, 'docs.html'), 'utf8')).toBe('docs');
  }
);
