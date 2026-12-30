// Run with the pinned djouallah/dax-sql checkout as the working directory.
import { readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const upstream = path => import(pathToFileURL(resolve(path)));
const { ordered, sameRows } = await upstream('conformance/tools/rows.mjs');
const { QUERIES } = await upstream('conformance/tools/sqlbi/queries.mjs');
const [action, dir] = process.argv.slice(2);
const read = path => JSON.parse(readFileSync(path, 'utf8'));
const write = (name, data) => writeFileSync(resolve(dir, name), JSON.stringify(data));
const engines = { duckdb: 'duckdb', iceblood: 'duckdb', polars: 'polars', lakesail: 'sparksql', gluten: 'sparksql' };
if (QUERIES.length !== 50 || new Set(QUERIES.map(q => q.id)).size !== 50) throw Error('Expected 50 distinct SQLBI queries');

async function compile() {
  const { createCompiler } = await upstream('src/index.js');
  const { tmslToModel } = await upstream('formats/tmsl.js');
  const bim = read('conformance/tools/sqlbi/model.bim');
  const model = tmslToModel(bim);
  const tables = {};
  for (const t of bim.model.tables) {
    const name = t.partitions[0].source.entityName.toLowerCase();
    (tables[name] ??= []).push(...t.columns.map(c => c.sourceColumn ?? c.name));
  }
  write('tables.json', tables);
  for (const dialect of new Set(Object.values(engines))) {
    const catalog = dialect === 'polars' ? 'lake' : 'onelake';
    const tableSource = t => {
      const name = (t.source?.entity ?? t.name).toLowerCase();
      if (!Object.hasOwn(tables, name)) throw Error(`Unknown table ${name}`);
      return `${catalog}.daxconf.sqlbi_10m_iceberg_${name}`;
    };
    const compiler = createCompiler(model, { dialect, tableSource });
    const jobs = QUERIES.map(({ id, dax }) => {
      try {
        const { sql } = compiler.planSql(dax, { unnest: true });
        return { id, sql };
      } catch (error) {
        console.error(dialect, id, error.message);
        return { id, status: 'compile error' };
      }
    });
    if (!jobs.some(q => q.sql)) throw Error(`No SQL compiled for ${dialect}`);
    for (const [engine, target] of Object.entries(engines)) {
      if (target === dialect) write(`${engine}.jobs.json`, jobs);
    }
  }
}

function report() {
  const rows = QUERIES.map(({ id, group }) => ({ id, group, cells: {} }));
  const versions = {};
  const summary = {};
  let reference;
  for (const engine of Object.keys(engines)) {
    const { version, results } = read(resolve(dir, `${engine}.json`));
    if (!version || results.length !== rows.length) throw Error(`Incomplete ${engine} run`);
    versions[engine] = version;
    reference ??= results;
    results.forEach(({ id, status, ms, data }, i) => {
      if (id !== rows[i].id) throw Error(`${engine}: unexpected query ${id}`);
      if (status === 'ok') {
        if (!Array.isArray(data) || !Number.isFinite(ms) || ms < 0) throw Error(`Invalid ${engine} ${id}`);
        if (engine === 'duckdb') status = 'reference';
        else if (!reference[i].data) status = 'no reference';
        else status = sameRows(data, reference[i].data, ordered(QUERIES[i].dax)) ? 'agree' : 'differ';
      } else if (!['compile error', 'error', 'timeout'].includes(status)) throw Error(`Unknown status: ${status}`);
      rows[i].cells[engine] = { status, ms };
    });
    const valid = cell => ['reference', 'agree'].includes(cell.status);
    const passed = rows.filter(r => valid(r.cells[engine]));
    if (!passed.length) throw Error(`No verified timings for ${engine}`);
    const times = passed.map(r => r.cells[engine].ms).sort((a, b) => a - b);
    const percentile = p => times[Math.ceil(times.length * p) - 1];
    summary[engine] = { count: times.length, total: times.reduce((a,b) => a+b, 0),
      p50: percentile(.5), p90: percentile(.9), p99: percentile(.99) };
  }
  for (const engine of Object.keys(engines)) {
    const shared = rows.filter(({ cells }) => cells.iceblood.status === 'agree' &&
      ['reference', 'agree'].includes(cells[engine].status));
    const total = key => shared.reduce((sum, row) => sum + row.cells[key].ms, 0);
    summary[engine].shared = shared.length;
    summary[engine].ratio = total('iceblood') ? total(engine) / total('iceblood') : null;
    console.log(engine, JSON.stringify(summary[engine]));
  }
  const { GITHUB_RUN_ID: run, GITHUB_SHA: revision, DAX_SHA: compiler } = process.env;
  write('sqlbi.json', { run, revision, compiler, versions, summary, rows });
}

if (action === 'compile') await compile();
else if (action === 'report') report();
else throw Error('Expected compile or report');
