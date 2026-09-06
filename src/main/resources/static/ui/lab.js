"use strict";
(() => {
  const { number, percent, queueLabel, comparable } = globalThis.LabModel;
  const $ = id => document.getElementById(id);
  const put = (id, value) => { $(id).textContent = value; };
  let runs = [], liveBusy = false, runsBusy = false, timer = null;
  const notice = (id, message, tone = "") => { put(id, message); $(id).className = `notice ${tone}`; };
  async function get(path) {
    // Тот же origin, что у Java-сервера: нет CORS, секретов и произвольного URL.
    // Таймаут отменяет именно HTTP-чтение, а не только ожидание Promise.
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 15000);
    try {
      const response = await fetch(path, { cache: "no-store", signal: controller.signal });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      return await response.json();
    } finally { clearTimeout(timeout); }
  }
  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text != null) node.textContent = text;
    if (className) node.className = className;
    return node;
  }
  async function refreshLive() {
    if (liveBusy) return; // Не наслаиваем polling поверх ещё не завершённого запроса.
    liveBusy = true; $("refresh-live").disabled = true;
    try {
      const [config, status, pool] = await Promise.all([get("/lab/config"), get("/lab/status"), get("/lab/backends")]);
      if (config.mode !== "proxy" || !Array.isArray(pool.backends)) throw new Error("Нужен профиль proxy");
      const allUp = pool.backends.length > 0 && pool.backends.every(b => b.health === "UP");
      const stamp = new Date().toLocaleTimeString("ru-RU");
      notice("connection", `API proxy доступен · ${allUp ? "все backend UP" : "есть backend не в UP"} · снимок ${stamp}. ${$("auto-refresh").checked ? "Автообновление включено." : "Обновление вручную."}`, allUp ? "" : "warning");
      put("proxy-health", "API UP"); $("proxy-health").className = "status up";
      for (const [id, value] of Object.entries({ active: status.active, "stream-limit": status.limit, queued: pool.queued, "queue-capacity": pool.queueCapacity, "pool-rejected": pool.rejected, "queue-expired": pool.queueExpired, retries: pool.retries, "local-completed": status.completed })) put(id, number(value));
      put("queue-timeout", queueLabel({ manifest: { proxyConfig: config } }).replace("очередь ", ""));
      $("backends").replaceChildren(...pool.backends.map(backend => {
        const node = element("div", null, "backend"), heading = element("div", null, "backend-header");
        heading.append(element("span", backend.id, "backend-id"), element("span", backend.health, `status ${backend.health === "UP" ? "up" : "down"}`));
        const meter = document.createElement("meter"); meter.min = 0; meter.max = Math.max(1, backend.limit); meter.value = backend.active; meter.setAttribute("aria-label", `Занятые слоты ${backend.id}`);
        node.append(heading, element("p", `${number(backend.active)} / ${number(backend.limit)} слотов · пик ${number(backend.peak)}`), meter);
        return node;
      }));
    } catch (error) {
      // При обрыве не оставляем вчерашние зелёные цифры в роли live-статуса.
      notice("connection", `Live-данные недоступны (${error.message}). Запусти ./gradlew lab и открой http://127.0.0.1:18080. Показатели ниже очищены.`, "error");
      for (const id of ["active", "stream-limit", "queued", "queue-capacity", "queue-timeout", "pool-rejected", "queue-expired", "retries", "local-completed"]) put(id, "—");
      put("proxy-health", "НЕТ ДАННЫХ"); $("proxy-health").className = "status down";
      $("backends").replaceChildren(element("p", "Состояние backend неизвестно.", "muted"));
    } finally { liveBusy = false; $("refresh-live").disabled = false; }
  }
  const runLabel = run => `${run.summary.scenario} · ${queueLabel(run)} · ${run.id.slice(0, 19).replace("T", " ")} UTC`;
  async function refreshRuns() {
    if (runsBusy) return;
    runsBusy = true; $("refresh-runs").disabled = true;
    const previous = $("run-select").value, comparison = $("compare-select").value;
    try {
      const catalog = await get("/lab/runs");
      runs = catalog.runs;
      if (!Array.isArray(runs)) throw new Error("Неизвестный формат каталога");
      $("run-content").hidden = !runs.length;
      const warnings = (catalog.warnings || []).join(" ");
      notice("catalog-status", runs.length ? `${runs.length} проверенных пакета. Незавершённых пропущено: ${catalog.incomplete}. ${warnings}` : `Завершённых пакетов пока нет. Запусти Gradle load, затем перечитай results. Незавершённых: ${catalog.incomplete}. ${warnings}`, warnings ? "warning" : "");
      for (const id of ["run-select", "compare-select"]) $(id).replaceChildren(...runs.map(run => {
        const option = element("option", runLabel(run)); option.value = run.id; return option;
      }));
      if (runs.some(run => run.id === previous)) $("run-select").value = previous;
      if (runs.some(run => run.id === comparison)) $("compare-select").value = comparison;
      else if (runs.length > 1) $("compare-select").selectedIndex = 1;
      if (runs.length) renderRun();
    } catch (error) {
      $("run-content").hidden = true;
      notice("catalog-status", `Не удалось прочитать results (${error.message}). Сохранённые файлы не изменены. Повтори «Перечитать results» после запуска proxy.`, "error");
    } finally { runsBusy = false; $("refresh-runs").disabled = false; }
  }
  function renderRun() {
    const run = runs.find(r => r.id === $("run-select").value); if (!run) return;
    const s = run.summary, m = s.overall;
    put("validity", s.measurementValid ? "VALID · локальный замер" : "INVALID · исключить из выводов");
    $("validity").className = `tag ${s.measurementValid ? "good" : "bad"}`;
    put("run-context", `${s.split} · seed ${s.seed} · окно ${number(s.windowMs / 1000)} с · local synthetic`);
    put("metric-g", number(m.sloSuccess)); put("metric-goodput", `${number(m.cohortSloGoodputRps, 3)} req/s · G / T`);
    put("metric-success", percent(m.offeredSloSuccess)); put("metric-denominator", `${number(m.sloSuccess)} / ${number(m.offered)} всех arrivals`);
    put("metric-ttft", `${number(m.completedTtftMs?.p95)} мс`); put("metric-samples", `N = ${number(m.completedTtftMs?.samples)} завершённых, не всех arrivals`);
    put("metric-429", number(m.httpStatuses?.["429"] ?? 0)); put("metric-completed", `Completed ${number(m.completed)} · HTTP 200 ${number(m.http200)}`);
    $("class-rows").replaceChildren(...Object.entries(s.byClass).map(([name, c]) => {
      const row = document.createElement("tr");
      [name, number(c.offered), number(c.completed), number(c.sloSuccess), percent(c.offeredSloSuccess)].forEach(value => row.append(element("td", value)));
      return row;
    }));
    put("run-lag", `Макс. dispatch lag ${number(m.dispatchLagMs?.max, 2)} / ${number(s.maxDispatchLagMs)} мс. ${s.measurementValid ? "Генератор признал замер валидным." : (s.invalidReasons || []).join(" ")}`);
    put("trace-hash", run.manifest.traceSha256);
    $("artifacts").replaceChildren(...["summary.json", "manifest.json", "trace.json", "requests.jsonl"].map(file => {
      const link = element("a", file.replace(".jsonl", " (raw)").replace(".json", ""));
      link.href = `/lab/runs/${encodeURIComponent(run.id)}/${file}`; link.download = `${run.id}-${file}`; return link;
    }));
    renderComparison();
  }
  function bars(id, values, labels, unit) {
    const max = Math.max(1, ...values.filter(Number.isFinite));
    $(id).replaceChildren(...values.map((value, index) => {
      const row = element("div", null, `bar-row ${index ? "second" : ""}`), heading = element("div", null, "bar-label");
      heading.append(element("span", labels[index]), element("strong", `${number(value)}${unit}`));
      const track = element("div", null, "bar-track"), fill = element("div", null, "bar-fill");
      fill.style.width = `${Number.isFinite(value) ? Math.max(0, value) / max * 100 : 0}%`; track.setAttribute("aria-hidden", "true");
      track.append(fill); row.append(heading, track); return row;
    }));
  }
  function renderComparison() {
    const a = runs.find(r => r.id === $("run-select").value), b = runs.find(r => r.id === $("compare-select").value);
    const check = comparable(a, b); $("comparison-charts").hidden = !check.ok;
    if (!check.ok) { notice("comparison-status", `Сравнение заблокировано: ${check.reasons.join(" ")}`, "warning"); return; }
    notice("comparison-status", "Trace, исходники/jar, SLO, среда и fake-профили совпадают. Допускается изменение только queueTimeout. Это проверка записанных метаданных, не доказательство преимущества.");
    const am = a.summary.overall, bm = b.summary.overall;
    const labels = [a, b].map((r, i) => `${i ? "B" : "A"} · ${queueLabel(r)}`);
    bars("g-bars", [am.sloSuccess, bm.sloSuccess], labels, "");
    bars("ttft-bars", [am.completedTtftMs.p95, bm.completedTtftMs.p95], labels.map((l, i) => `${l} · N=${[am, bm][i].completedTtftMs.samples}`), " мс");
    const delta = am.sloSuccess - bm.sloSuccess;
    put("comparison-insight", `A относительно B: ${delta > 0 ? "+" : ""}${number(delta)} полностью выполненных в SLO; HTTP 429 — ${number(am.httpStatuses?.["429"] ?? 0)} против ${number(bm.httpStatuses?.["429"] ?? 0)}. Меньший p95 сам по себе не означает лучший результат.`);
  }
  function polling() {
    clearInterval(timer); timer = null;
    if ($("auto-refresh").checked && !document.hidden) timer = setInterval(refreshLive, 2000);
  }
  $("refresh-live").addEventListener("click", refreshLive);
  $("refresh-runs").addEventListener("click", refreshRuns);
  $("run-select").addEventListener("change", renderRun);
  $("compare-select").addEventListener("change", renderComparison);
  $("auto-refresh").addEventListener("change", () => { polling(); refreshLive(); });
  document.addEventListener("visibilitychange", polling);
  window.addEventListener("pagehide", () => clearInterval(timer));
  refreshLive(); refreshRuns();
})();
