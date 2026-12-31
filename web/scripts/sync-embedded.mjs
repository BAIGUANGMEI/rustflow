import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { syncEmbedded } from './embedded-assets.mjs';

const web = fileURLToPath(new URL('../', import.meta.url));
const target = path.resolve(web, '..', 'crates', 'rustflow-server', 'src', 'ui');
const chunks = syncEmbedded(path.join(web, 'dist'), target);
console.log(`Synced embedded UI and ${chunks.length} JS chunks to ${target}`);
