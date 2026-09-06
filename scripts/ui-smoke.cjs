// Read-only HTTP smoke уже запущенного локального окружения.
// Здесь нет POST-запросов, генерации нагрузки или изменения файлов.
// Выполнять: node scripts/ui-smoke.cjs (default-порты scripts/run-lab.sh).
const assert = require('node:assert/strict');

const origin = 'http://127.0.0.1:18080';

async function response(path) {
  return fetch(origin + path, { signal: AbortSignal.timeout(15_000) });
}

(async () => {
  const staticResources = [
    ['/', 'MYCORRHIZA'],
    ['/ui/lab.css', '.topology'],
    ['/ui/model.js', 'comparable'],
    ['/ui/lab.js', 'refreshLive']
  ];
  for (const [path, marker] of staticResources) {
    const result = await response(path);
    assert.equal(result.status, 200, path);
    assert.ok((await result.text()).includes(marker), path);
  }

  const pool = await (await response('/lab/backends')).json();
  assert.equal(pool.backends.length, 2);
  assert.ok(pool.backends.every(backend => backend.health === 'UP'));

  const catalogResponse = await response('/lab/runs');
  assert.equal(catalogResponse.status, 200);
  assert.equal(catalogResponse.headers.get('cache-control'), 'no-store');
  const catalog = await catalogResponse.json();
  assert.ok(Array.isArray(catalog.runs));
  assert.ok(Array.isArray(catalog.warnings));

  // Endpoint скачивания не должен превращаться в произвольный file server.
  assert.equal((await response('/lab/runs/missing/.env')).status, 404);
  assert.equal((await response('/lab/runs/missing/summary.json')).status, 404);

  const logical = await (await response('/lab/status')).json();
  assert.equal(logical.active, 0);
  assert.equal(pool.queued, 0);
  console.log(`HTTP smoke OK: ${staticResources.length} static resources, 2 healthy backends, ${catalog.runs.length} available runs; no inference traffic.`);
})().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
