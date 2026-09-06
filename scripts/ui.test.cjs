// Нет npm-зависимостей: node --test проверяет вычисления и DOM-контракты.
// Это не визуальная проверка в браузере: CSS и реальный layout проверяются отдельно.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const root = path.resolve(__dirname, '..');
const model = require('../src/main/resources/static/ui/model.js');
const read = relative => fs.readFileSync(path.join(root, relative), 'utf8');
const clone = value => JSON.parse(JSON.stringify(value));

function metrics({ offered = 29, completed = 20, sloSuccess = 16, ttft = 480 } = {}) {
  return {
    offered, sent: offered, http200: completed, completed, sloSuccess,
    withoutFirstContent: 0,
    outcomes: { completed },
    httpStatuses: { '200': completed, '429': offered - completed },
    offeredRps: offered / 12,
    cohortSloGoodputRps: sloSuccess / 12,
    offeredSloSuccess: sloSuccess / offered,
    dispatchLagMs: { samples: offered, p50: 1, p95: 4, p99: 6, max: 7 },
    completedTtftMs: { samples: completed, p50: 300, p95: ttft, p99: ttft, max: ttft },
    completedE2eMs: { samples: completed, p50: 900, p95: 2200, p99: 2200, max: 2200 },
    perRequestMaxContentGapMs: { samples: completed, p50: 70, p95: 95, p99: 95, max: 95 }
  };
}

function syntheticRun(id, queueMs, options = {}) {
  const overall = metrics(options);
  return {
    id,
    summary: {
      schemaVersion: 1,
      scenario: options.scenario || 'spike',
      split: 'training',
      seed: 101,
      windowMs: 12_000,
      measurementValid: true,
      invalidReasons: [],
      maxDispatchLagMs: 50,
      overall,
      byClass: {
        short: metrics({ offered: 20, completed: 16, sloSuccess: 14, ttft: 430 }),
        long: metrics({ offered: 9, completed: 4, sloSuccess: 2, ttft: 520 })
      }
    },
    manifest: {
      schemaVersion: 1,
      kind: 'local-synthetic-calibration-v1',
      traceSha256: 'same-trace',
      localJarSha256: 'same-jar',
      sourceSha256: { 'src/a.java': 'same-source', 'build.gradle': 'same-build' },
      environment: { java: '21', os: 'test', arch: 'test', availableProcessors: 4 },
      loadgenLimits: { maxInFlight: 128, maxDispatchLagMs: 50 },
      requestTemplate: 'synthetic-v1',
      warmupRequests: 4,
      proxyConfig: {
        mode: 'proxy', policy: 'least-in-flight-v1', processId: 100,
        streamLimit: 32,
        settings: {
          backends: [
            { id: 'fake-a', baseUrl: 'http://127.0.0.1:18081', maxConcurrent: 2, healthPath: '/lab/health' },
            { id: 'fake-b', baseUrl: 'http://127.0.0.1:18082', maxConcurrent: 2, healthPath: '/lab/health' }
          ],
          connectTimeout: 'PT1S', eventTimeout: 'PT3S', totalTimeout: 'PT30S',
          maxEventBytes: 65_536, queueCapacity: 8, queueTimeout: `PT${queueMs / 1000}S`,
          maxAttempts: 2, healthInterval: 'PT1S', healthTimeout: 'PT0.5S'
        }
      },
      fakeConfigs: {
        'fake-a': { mode: 'fake', policy: 'fake', processId: 200, streamLimit: 2, settings: { prefillDelay: 'PT0.2S', chunkDelay: 'PT0.06S' } },
        'fake-b': { mode: 'fake', policy: 'fake', processId: 201, streamLimit: 2, settings: { prefillDelay: 'PT0.35S', chunkDelay: 'PT0.09S' } }
      },
      backendsAfter: {
        queued: 0, queueCapacity: 8, rejected: 9, queueExpired: 0, retries: 0,
        backends: [
          { id: 'fake-a', health: 'UP', active: 0, limit: 2, peak: 2 },
          { id: 'fake-b', health: 'UP', active: 0, limit: 2, peak: 2 }
        ]
      },
      logicalAfter: { active: 0, peak: 5, started: offeredSafe(overall), completed: overall.completed, cancelled: 0, failed: 0, rejected: 9, emittedEvents: 200, limit: 32 }
    }
  };
}

function offeredSafe(overall) {
  return Number.isFinite(overall.offered) ? overall.offered : 0;
}

test('null / NaN never become a measured zero; labels preserve units', () => {
  assert.equal(model.number(null), '—');
  assert.equal(model.number(NaN), '—');
  assert.equal(model.number(0), '0');
  assert.equal(model.percent(null), '—');
  assert.equal(model.percent(20 / 29), '69,0%');
  assert.equal(model.queueLabel(syntheticRun('a', 500)), 'очередь 500 мс');
});

test('compatible runs pass; another scenario and the same run do not', () => {
  const a = syntheticRun('a', 500);
  const b = syntheticRun('b', 150);
  assert.deepEqual(model.comparable(a, b), { ok: true, reasons: [] });
  assert.equal(model.comparable(a, syntheticRun('c', 150, { scenario: 'normal' })).ok, false);
  assert.equal(model.comparable(a, a).ok, false);
});

test('invalid measurements and changed experiment inputs are rejected', () => {
  const a = syntheticRun('a', 500);
  for (const mutate of [
    b => { b.summary.measurementValid = false; },
    b => { b.manifest.traceSha256 = 'different'; },
    b => { b.manifest.localJarSha256 = 'different'; },
    b => { b.manifest.sourceSha256.extra = 'different'; },
    b => { b.summary.split = 'holdout'; },
    b => { b.summary.maxDispatchLagMs = 100; },
    b => { b.manifest.fakeConfigs['fake-a'].streamLimit = 7; },
    b => { b.manifest.proxyConfig.settings.maxAttempts = 3; },
    b => { delete b.manifest.loadgenLimits; }
  ]) {
    const b = syntheticRun('b', 150);
    mutate(b);
    assert.equal(model.comparable(a, b).ok, false);
  }
});

test('object key order and fresh process IDs are not performance differences', () => {
  const a = syntheticRun('a', 500);
  const b = syntheticRun('b', 150);
  b.manifest.sourceSha256 = Object.fromEntries(Object.entries(b.manifest.sourceSha256).reverse());
  b.manifest.proxyConfig.processId = 123_456;
  b.manifest.fakeConfigs['fake-a'].processId = 654_321;
  assert.equal(model.comparable(a, b).ok, true);
});

test('dashboard scripts parse; fixed DOM references exist; no remote dependencies', () => {
  const html = read('src/main/resources/static/index.html');
  const script = read('src/main/resources/static/ui/lab.js');
  new vm.Script(script, { filename: 'ui/lab.js' });
  const elementIds = [...html.matchAll(/\bid="([^"]+)"/g)].map(match => match[1]);
  assert.equal(new Set(elementIds).size, elementIds.length, 'duplicate HTML IDs');
  for (const match of script.matchAll(/(?:\$|getElementById|put)\("([^"]+)"/g)) {
    assert.ok(elementIds.includes(match[1]), `missing ${match[1]}`);
  }
  assert.doesNotMatch(html, /<(?:script|link)[^>]+(?:src|href)="https?:/);
  assert.doesNotMatch(script, /\.innerHTML\s*=/);
});

// Минимальный DOM-double проверяет ветвления настоящего JS, не внешний вид.
function documentDouble(html) {
  class Element {
    constructor() {
      this.children = [];
      this.listeners = {};
      this.attributes = {};
      this.style = {};
      this.textContent = '';
      this.className = '';
      this.checked = false;
      this.hidden = false;
      this.disabled = false;
      this._value = undefined;
    }
    get value() { return this._value ?? this.children[0]?.value ?? ''; }
    set value(value) { this._value = value; }
    set selectedIndex(index) { this._value = this.children[index]?.value ?? ''; }
    append(...nodes) { this.children.push(...nodes); }
    replaceChildren(...nodes) { this.children = nodes; this._value = undefined; }
    setAttribute(name, value) { this.attributes[name] = value; }
    addEventListener(name, handler) { this.listeners[name] = handler; }
  }
  const nodes = Object.fromEntries([...html.matchAll(/\bid="([^"]+)"/g)].map(match => [match[1], new Element()]));
  const document = {
    hidden: false,
    getElementById: id => nodes[id],
    createElement: () => new Element(),
    addEventListener() {}
  };
  return { nodes, document };
}

test('dashboard renders evidence, blocks incompatible pair, and clears stale live counters', async () => {
  const { document, nodes } = documentDouble(read('src/main/resources/static/index.html'));
  const a = syntheticRun('2026-09-07T10-00-00Z-a', 500);
  const b = syntheticRun('2026-09-07T10-01-00Z-b', 150);
  const incompatible = syntheticRun('2026-09-07T10-02-00Z-c', 150, { scenario: 'normal' });
  let offline = false;
  const bodies = {
    '/lab/config': a.manifest.proxyConfig,
    '/lab/status': a.manifest.logicalAfter,
    '/lab/backends': a.manifest.backendsAfter,
    '/lab/runs': { runs: [a, b, incompatible], warnings: [], incomplete: 0 }
  };
  const context = vm.createContext({
    LabModel: model,
    document,
    window: { addEventListener() {} },
    AbortController,
    setTimeout: () => 0,
    clearTimeout() {},
    setInterval: () => 0,
    clearInterval() {},
    fetch: async url => {
      if (offline) throw new Error('offline');
      return { ok: true, json: async () => clone(bodies[url]) };
    }
  });
  vm.runInContext(read('src/main/resources/static/ui/lab.js'), context);
  await new Promise(resolve => setImmediate(resolve));

  assert.equal(nodes['run-content'].hidden, false);
  assert.equal(nodes['metric-g'].textContent, '16');
  assert.equal(nodes['comparison-charts'].hidden, false);
  assert.equal(nodes.backends.children.length, 2);
  assert.equal(nodes.artifacts.children.length, 4);
  assert.equal(nodes['class-rows'].children.length, 2);

  nodes['compare-select'].value = incompatible.id;
  nodes['compare-select'].listeners.change();
  assert.equal(nodes['comparison-charts'].hidden, true);
  assert.match(nodes['comparison-status'].textContent, /заблокировано/);

  offline = true;
  await nodes['refresh-live'].listeners.click();
  assert.equal(nodes.active.textContent, '—');
  assert.equal(nodes['local-completed'].textContent, '—');
  assert.match(nodes.connection.textContent, /недоступны/);
});
