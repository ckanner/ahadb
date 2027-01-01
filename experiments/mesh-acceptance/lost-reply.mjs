// Intentionally exit after COMMIT without a client reply, checkpoint or close.
import { closeSync, openSync } from 'node:fs';
import { begin, first, open, stage } from './fixture.mjs';

const [engine, file] = process.argv.slice(2);
closeSync(openSync(file, 'wx', 0o600));
const db = await open(engine, file, true);
await begin(db, engine);
await stage(db, first);
await db.exec('COMMIT');
process.exit(73);
