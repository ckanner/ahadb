// Optional comparison against a separate checkout of the same synthetic Mesh fixture.
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

export async function compareTurso(t, root, reverse, snapshots) {
  const source = process.env.MESH_ACCEPTANCE_DIR;
  assert.ok(source, 'MESH_ACCEPTANCE_DIR must point to experiments/mesh-acceptance');
  const manifest = JSON.parse(readFileSync(resolve(source, 'package.json'), 'utf8'));
  assert.equal(manifest.name, '@ahadb/mesh-acceptance');
  assert.equal(manifest.dependencies['@tursodatabase/database'], '0.8.4');
  const installed = resolve(source, 'node_modules/@tursodatabase/database/package.json');
  assert.equal(JSON.parse(readFileSync(installed, 'utf8')).version, '0.8.4');
  const fixture = await import(pathToFileURL(resolve(source, 'fixture.mjs')));
  const dir = mkdtempSync(join(root, 'turso-'));
  const connections = [];
  t.after(async () => {
    try {
      for (const db of connections.reverse()) await db.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
  for (const init of [true, false, false]) {
    connections.push(await fixture.open('turso', join(dir, 'work.db'), init));
  }
  const [a, b, reader] = connections;
  const { first, second, begin, stage } = fixture;
  await Promise.all([begin(a, 'turso'), begin(b, 'turso')]);
  await Promise.all([stage(a, { ...first, seq: reverse ? 2 : 1 }), stage(b, { ...second, seq: reverse ? 1 : 2 })]);
  const scan = async sql => (await fixture.rows(reader, sql)).map(row => Object.values(row));
  for (const [i, writer] of [null, reverse ? b : a, reverse ? a : b].entries()) {
    if (writer) await writer.exec('COMMIT');
    const actual = {
      task: await scan('SELECT operation_id,status,visible_at,attempt,lease_owner,lease_until FROM task ORDER BY operation_id'),
      slot: await scan('SELECT id,holder FROM slot ORDER BY id'),
      message: await scan('SELECT id,content,created_at,position FROM message ORDER BY id'),
      event: await scan('SELECT seq,operation_id,attempt FROM event ORDER BY seq'),
      journal: await scan('SELECT operation_id,step_id,request,hex(result) AS bytes FROM journal ORDER BY operation_id'),
    };
    assert.deepEqual(actual, snapshots[i]);
  }
  t.diagnostic('Turso 0.8.4 and PG agree on 3 committed prefixes across 5 tables');
}
