import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { check } from '../../../sdk/node/test/check-coverage.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const directory = mkdtempSync(join(tmpdir(), 'ahadb-node-unit-'));
try {
  const result = spawnSync(process.execPath, [
    '--test', '--test-reporter=tap', '--experimental-test-coverage', '--test-coverage-include=src/*.js',
    '--test-coverage-lines=100', '--test-coverage-branches=100', '--test-coverage-functions=100',
    'test/unit.test.js',
  ], { cwd: root, env: { ...process.env, NODE_V8_COVERAGE: directory }, stdio: 'inherit', timeout: 30000 });
  assert.equal(result.status, 0);
  const expected = new Map();
  for (const entry of readdirSync(join(root, 'src'), { withFileTypes: true })) {
    assert.ok(entry.isFile() && entry.name.endsWith('.js'), 'unclassified Node source');
    const path = join(root, 'src', entry.name);
    expected.set(path, readFileSync(path, 'utf8').length);
  }
  const reports = readdirSync(directory).filter(name => /^coverage-.*\.json$/.test(name))
    .map(name => JSON.parse(readFileSync(join(directory, name), 'utf8')));
  for (const [name, result] of check(expected, reports)) console.log(name, result);
} finally {
  rmSync(directory, { recursive: true, force: true });
}
