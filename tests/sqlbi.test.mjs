// Run from the pinned dax-sql checkout, as in sqlbi.yml.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';

const script = fileURLToPath(new URL('../.github/scripts/sqlbi.mjs', import.meta.url));
const { QUERIES } = await import(pathToFileURL(resolve('conformance/tools/sqlbi/queries.mjs')));

test('full answers determine agreement and paired timings, not row counts', t => {
  const dir = mkdtempSync(join(tmpdir(), 'sqlbi-test-'));
  t.after(() => rmSync(dir, { recursive: true }));
  const report = () => spawnSync(process.execPath, [script, 'report', dir], { encoding: 'utf8' });
  const save = (engine, results) => writeFileSync(join(dir, `${engine}.json`),
    JSON.stringify({ version: 'test', results }));
  const results = QUERIES.map(({ id }) => ({ id, status: 'ok', ms: 2, data: [[1], [1], [null]] }));
  results[0] = { id: results[0].id, status: 'timeout' };
  save('duckdb', results);
  save('iceblood', results);
  save('lakesail', results);
  save('gluten', results);
  const other = results.map(r => ({ id: r.id, status: 'ok', ms: 4, data: [[1], [1], [null]] }));
  other[1].data = [[1], [null], [null]];
  other[2].data = [[1], [1], ['']];
  other[3].ms = 100;
  other[3].status = 'error';
  save('polars', other);
  const run = report();
  assert.equal(run.status, 0, run.stderr);
  const { rows, summary } = JSON.parse(readFileSync(join(dir, 'sqlbi.json')));
  assert.deepEqual(rows.slice(0, 4).map(r => r.cells.polars.status),
    ['no reference', 'differ', 'differ', 'error']);
  assert.deepEqual(summary.polars, { count: 46, total: 184, p50: 4, p90: 4, p99: 4, shared: 46, ratio: 2 });
  assert.ok(!('data' in rows[4].cells.polars));
  save('gluten', results.slice(1));
  assert.match(report().stderr, /Incomplete gluten run/);
  save('gluten', results.toReversed());
  assert.match(report().stderr, /unexpected query/);
});
