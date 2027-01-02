// Only the fixture's private scratch directory, never an arbitrary target.
import assert from 'node:assert/strict';
import { lstatSync, readFileSync, realpathSync, writeSync } from 'node:fs';
import { join } from 'node:path';
import { turso } from './fixture.mjs';
import { replay } from './frames.mjs';

const cwd = realpathSync('.');
assert.match(cwd, /^\/(?:private\/)?tmp\/ahadb-mesh-pg-[a-zA-Z0-9]{6}$/);
const file = join(cwd, 'rehearsal.db');
assert.ok(lstatSync(file).isFile());
const { point, frame, anchor } = JSON.parse(readFileSync(0, 'utf8'));
assert.ok(['before-commit', 'after-commit'].includes(point));
const db = await turso(file);
await replay(db, frame, anchor, (where) => {
  if (where === point) {
    writeSync(1, 'reached ' + where + '\n');
    process.kill(process.pid, 'SIGKILL');
  }
});
assert.fail('kill point not reached');
