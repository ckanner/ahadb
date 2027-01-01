// Private, disposable PostgreSQL only. Never accept a connection string or data directory.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { appendFileSync, existsSync, mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';

export async function cluster() {
  const bin = process.env.PG_BIN;
  assert.ok(bin && isAbsolute(bin), 'set PG_BIN to the absolute PostgreSQL 18/19 bin directory');
  for (const key of Object.keys(process.env)) if (key.startsWith('PG')) delete process.env[key];
  const { Client } = await import('pg');
  const root = realpathSync(mkdtempSync('/tmp/ahadb-mesh-pg-'));
  const data = join(root, 'data');
  const port = 55432;
  const user = 'ahadb_fixture';
  const run = (tool, ...args) => execFileSync(join(bin, tool), args, {
    cwd: root, encoding: 'utf8', timeout: 30000, killSignal: 'SIGKILL',
    env: { HOME: root, TMPDIR: root, PATH: '/usr/bin:/bin', LC_ALL: 'C' },
  });
  const control = (...args) => run('pg_ctl', '-D', data, '-w', '-t', '20', ...args);
  const pid = join(data, 'postmaster.pid');
  function close() {
    if (existsSync(pid)) {
      try {
        control('stop', '-m', 'fast');
      } catch (e) {
        if (existsSync(pid)) control('stop', '-m', 'immediate');
        console.error('Fast shutdown failed', e.message);
        process.exitCode = 1;
      }
    }
    assert.equal(existsSync(pid), false, 'refusing to delete an active cluster');
    rmSync(root, { recursive: true, force: true });
    assert.equal(existsSync(root), false);
    process.off('exit', close);
    clearTimeout(timer);
  }
  process.once('exit', close);
  process.once('SIGTERM', () => process.exit(143));
  process.once('SIGINT', () => process.exit(130));
  const timer = setTimeout(() => process.exit(124), 90000).unref();
  const version = run('postgres', '--version').trim();
  const release = /^postgres \(PostgreSQL\) (18|19)\.(\d+)(?: |$)/.exec(version);
  assert.ok(release, 'expected PostgreSQL 18 or 19');
  const versionNumber = Number(release[1]) * 10000 + Number(release[2]);
  run('initdb', '-D', data, '--no-locale', '-E', 'UTF8', '-U', user,
    '--auth-local=trust', '--auth-host=reject');
  appendFileSync(join(data, 'postgresql.conf'), `
listen_addresses = ''
unix_socket_directories = '${root}'
unix_socket_permissions = 0700
port = ${port}
shared_buffers = '16MB'
max_connections = 12
statement_timeout = '8s'
lock_timeout = '5s'
idle_in_transaction_session_timeout = '15s'
`);
  control('start', '-l', join(root, 'server.log'));
  console.log(version, 'private Unix socket');
  async function connect(t) {
    const db = new Client({ host: root, port, database: 'postgres', user, ssl: false,
      connectionTimeoutMillis: 3000, query_timeout: 10000 });
    t.after(() => db.end());
    await db.connect();
    const { rows } = await db.query(`
      SELECT current_setting('data_directory') AS dir, inet_server_addr() AS ip,
        current_setting('listen_addresses') AS tcp, current_setting('fsync') AS fsync,
        current_setting('server_version_num')::int AS version,
        current_setting('synchronous_commit') AS sync, current_setting('transaction_isolation') AS iso`);
    assert.deepEqual(rows, [{ dir: data, ip: null, tcp: '', fsync: 'on', version: versionNumber, sync: 'on', iso: 'read committed' }]);
    return db;
  }
  return { connect, close, root };
}
