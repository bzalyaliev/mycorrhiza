/* Чистые функции вынесены из DOM: их можно проверить node --test без браузера.
   Здесь нет Reactor. В браузере асинхронность — Promise/async-await; в сервере — Mono/Flux. */
"use strict";
((root) => {
  const number = (value, digits = 0) => Number.isFinite(value)
    ? new Intl.NumberFormat("ru-RU", { maximumFractionDigits: digits, minimumFractionDigits: digits }).format(value) : "—";
  const percent = value => Number.isFinite(value) ? `${number(value * 100, 1)}%` : "—";
  const seconds = value => /^PT[\d.]+S$/.test(value || "") ? Number(value.slice(2, -1)) : null;
  const queueLabel = run => {
    const value = seconds(run.manifest?.proxyConfig?.settings?.queueTimeout);
    return value === null ? "очередь ?" : `очередь ${number(value * 1000)} мс`;
  };
  const canonical = value => JSON.stringify(normalize(value));
  function normalize(value) {
    if (Array.isArray(value)) return value.map(normalize);
    if (value && typeof value === "object") return Object.fromEntries(Object.keys(value).sort().map(key => [key, normalize(value[key])]));
    return value;
  }
  const omit = (value, keys) => Object.fromEntries(Object.entries(value || {}).filter(([key]) => !keys.includes(key)));
  const fakeProfiles = run => Object.fromEntries(Object.entries(run.manifest?.fakeConfigs || {}).map(([id, config]) => [id, omit(config, ["processId"])]));
  const proxyProfile = run => {
    const config = omit(run.manifest?.proxyConfig, ["processId"]);
    return { ...config, settings: omit(config.settings, ["queueTimeout"]) };
  };
  function comparable(a, b) {
    if (!a || !b) return { ok: false, reasons: ["Нужны два завершённых запуска."] };
    if (a.id === b.id) return { ok: false, reasons: ["Выбери другой запуск для сравнения."] };
    const reasons = [];
    if (a.summary?.measurementValid !== true || b.summary?.measurementValid !== true) reasons.push("Один из замеров measurementValid=false.");
    const same = (x, y) => canonical(x) === canonical(y);
    const am = a.manifest, bm = b.manifest;
    for (const run of [a, b]) {
      const metrics = run.summary?.overall;
      if (!metrics || !Number.isFinite(metrics.sloSuccess) || !Number.isFinite(metrics.offered)
        || !metrics.completedTtftMs || !Number.isFinite(metrics.completedTtftMs.samples)) {
        reasons.push("Не хватает полей метрик для сравнения.");
      }
    }
    if (am?.kind !== "local-synthetic-calibration-v1" || bm?.kind !== "local-synthetic-calibration-v1") reasons.push("Этот экран сравнивает только локальные synthetic calibration runs одной версии.");
    for (const field of ["traceSha256", "localJarSha256", "sourceSha256", "environment", "loadgenLimits", "requestTemplate", "warmupRequests"]) {
      if (am?.[field] == null || bm?.[field] == null || !same(am[field], bm[field])) reasons.push(`Не совпадает или отсутствует ${field}.`);
    }
    for (const field of ["split", "seed", "scenario", "windowMs", "maxDispatchLagMs"]) {
      if (a.summary?.[field] == null || !same(a.summary[field], b.summary?.[field])) reasons.push(`Различается ${field}.`);
    }
    if (!am?.proxyConfig?.settings || !bm?.proxyConfig?.settings || !same(proxyProfile(a), proxyProfile(b))) reasons.push("Настройки proxy отличаются не только временем очереди.");
    if (!Object.keys(fakeProfiles(a)).length || !same(fakeProfiles(a), fakeProfiles(b))) reasons.push("Различаются или отсутствуют fake-профили/лимиты.");
    return { ok: reasons.length === 0, reasons };
  }
  const api = { number, percent, queueLabel, comparable, canonical };
  root.LabModel = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})(globalThis);
