package dev.mycorrhiza.load;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** CLI orchestration и запись evidence pack; disk I/O находится вне HTTP event-loop. */
public final class LoadGenerator {
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        if (args.length != 11) throw new IllegalArgumentException("Run with Gradle load task; see BENCHMARKING.md");
        String scenario = args[0], split = args[5];
        int maxInFlight = Integer.parseInt(args[7]);
        long maxLagMs = Long.parseLong(args[8]);
        OpenLoopRunner runner = new OpenLoopRunner(maxInFlight, maxLagMs);
        URI origin = URI.create(args[6]);
        LoadTrace trace;
        if (args[10].isBlank()) {
            trace = LoadTrace.generate(scenario, split, Long.parseLong(args[1]),
                    Math.multiplyExact(Long.parseLong(args[2]), 1000), Double.parseDouble(args[3]), Double.parseDouble(args[4]));
        } else {
            Path saved = Path.of(args[10]);
            if (Files.size(saved) > 8 * 1024 * 1024) throw new IllegalArgumentException("Trace exceeds 8 MiB");
            trace = JSON.readValue(saved.toFile(), LoadTrace.class);
        }
        Path root = Path.of(args[9]).toAbsolutePath().normalize();
        Files.createDirectories(root);
        // Advisory lock предотвращает два наших CLI-прогона в одном results root.
        // Это не глобальная блокировка чужих клиентов: загрязнение дополнительно
        // ищем по delta server counters, и прогоны должны запускаться отдельно.
        try (FileChannel lockFile = FileChannel.open(root.resolve(".loadgen.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             var lock = lockFile.tryLock()) {
            if (lock == null) throw new IllegalStateException("Another load run owns this results directory");
            String name = Instant.now().toString().replace(':', '-') + "-" + trace.scenario() + "-" + UUID.randomUUID().toString().substring(0, 8);
            Path directory = Files.createDirectory(root.resolve(name));
            System.out.println("Evidence directory: " + directory);
            writeJson(directory.resolve("trace.json"), trace);
            Map<String, Object> manifest = new LinkedHashMap<>();
            manifest.put("schemaVersion", 1);
            manifest.put("kind", "local-synthetic-calibration-v1");
            manifest.put("target", origin.toString());
            manifest.put("createdUtc", Instant.now().toString());
            manifest.put("traceSha256", sha(directory.resolve("trace.json")));
            manifest.put("sourceSha256", sourceHashes());
            manifest.put("localJarSha256", Files.isRegularFile(Path.of("build/libs/mycorrhiza.jar"))
                    ? sha(Path.of("build/libs/mycorrhiza.jar")) : "not-present");
            manifest.put("binaryIdentityCaveat", "Local jar/source hashes are recorded; running server binary is not cryptographically attested");
            manifest.put("environment", Map.of("java", System.getProperty("java.version"), "os", System.getProperty("os.name"),
                    "arch", System.getProperty("os.arch"), "availableProcessors", Runtime.getRuntime().availableProcessors()));
            manifest.put("loadgenLimits", Map.of("maxInFlight", maxInFlight, "maxDispatchLagMs", maxLagMs));
            manifest.put("requestTemplate", "fake-text-v1; model=fake-llm; stream=true; max_tokens=trace.maxTokens; fixed synthetic fact 7319 + request ID");
            manifest.put("timing", "Offsets use client System.nanoTime. sentNs is client subscription start, NOT measured TCP wire-send time.");
            manifest.put("warmupRequests", 4);
            writeJson(directory.resolve("manifest-start.json"), manifest);
            try (MeasuredStreamClient client = new MeasuredStreamClient(origin, maxInFlight)) {
                JsonNode config = client.status("/lab/config").block();
                if (!"proxy".equals(config.path("mode").asText())
                        || !"least-in-flight-v1".equals(config.path("policy").asText())) {
                    throw new IllegalStateException("This calibration CLI expects the local least-in-flight proxy");
                }
                manifest.put("proxyConfig", config);
                Map<String, JsonNode> fakeConfigs = new LinkedHashMap<>();
                for (JsonNode backend : config.path("settings").path("backends")) {
                    // Дополнительная проверка каждого origin: loopback proxy не
                    // должен незаметно превратить этот эксперимент в платный API load.
                    try (MeasuredStreamClient fake = new MeasuredStreamClient(URI.create(backend.path("baseUrl").asText()), 1)) {
                        JsonNode fakeConfig = fake.status("/lab/config").block();
                        if (!"fake".equals(fakeConfig.path("mode").asText())) throw new IllegalStateException("Backend is not a fake lab");
                        fakeConfigs.put(backend.path("id").asText(), fakeConfig);
                    }
                }
                if (fakeConfigs.isEmpty()) throw new IllegalStateException("No configured fake backends");
                manifest.put("fakeConfigs", fakeConfigs);
                awaitDrained(client);
                for (int i = 0; i < 4; i++) {
                    var warmup = new LoadTrace.Request(i, 0, "short", 1, 5000, 10_000, 2000);
                    var result = client.measure(warmup, System.nanoTime()).block(Duration.ofSeconds(12));
                    if (!result.outcome().equals("completed")) throw new IllegalStateException("Warmup failed: " + result.outcome());
                }
                JsonNode before = awaitDrained(client);
                JsonNode logicalBefore = client.status("/lab/status").block();
                manifest.put("backendsBefore", before);
                manifest.put("logicalBefore", logicalBefore);
                manifest.put("measurementInvocationUtc", Instant.now().toString());
                System.out.printf("%s/%s seed=%d: %d scheduled requests over %.1f s; warmup excluded%n",
                        trace.split(), trace.scenario(), trace.seed(), trace.requests().size(), trace.windowMs() / 1000.0);
                List<RequestResult> results = runner.run(trace, client::measure);
                // Записываем только после измерения: файловая система не тормозит
                // отправку arrivals и не выполняется на сетевом event-loop.
                try (var writer = Files.newBufferedWriter(directory.resolve("requests.jsonl"), StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW)) {
                    for (var result : results) { writer.write(JSON.writeValueAsString(result)); writer.newLine(); }
                }
                List<String> invalid = new ArrayList<>();
                try {
                    JsonNode after = awaitDrained(client);
                    JsonNode logicalAfter = client.status("/lab/status").block();
                    manifest.put("backendsAfter", after);
                    manifest.put("logicalAfter", logicalAfter);
                    long observed = delta(logicalAfter, logicalBefore, "started") + delta(logicalAfter, logicalBefore, "rejected");
                    long sent = results.stream().filter(r -> r.sentNs() != null).count();
                    if (observed != sent) invalid.add("server_request_count_mismatch_or_external_traffic");
                    manifest.put("upstreamAttemptsDelta", delta(after, before, "admittedAttempts"));
                    manifest.put("retriesDelta", delta(after, before, "retries"));
                    JsonNode finalConfig = client.status("/lab/config").block();
                    if (!config.equals(finalConfig)) invalid.add("proxy_configuration_or_process_changed");
                } catch (RuntimeException error) {
                    invalid.add("post_run_snapshot_or_drain_failed");
                }
                RunSummary summary = RunSummary.from(trace, results, maxLagMs, invalid);
                writeJson(directory.resolve("summary.json"), summary);
                Files.writeString(directory.resolve("summary.md"), markdown(summary), StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
                manifest.put("finishedUtc", Instant.now().toString());
                manifest.put("measurementValid", summary.measurementValid());
                manifest.put("requestsSha256", sha(directory.resolve("requests.jsonl")));
                manifest.put("summarySha256", sha(directory.resolve("summary.json")));
                writeJson(directory.resolve("manifest.json"), manifest);
                // UI/анализатор должен требовать этот маркер. Оборванный CLI с
                // одним manifest-start.json — не завершённый эксперимент.
                Files.writeString(directory.resolve("COMPLETE"), "Evidence pack fully written\n", StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
                System.out.print(markdown(summary));
                if (!summary.measurementValid()) throw new IllegalStateException("Invalid measurement; results retained: " + summary.invalidReasons());
            }
        }
    }

    private static JsonNode awaitDrained(MeasuredStreamClient client) throws InterruptedException {
        long start = System.nanoTime();
        while (System.nanoTime() - start < Duration.ofSeconds(5).toNanos()) {
            JsonNode backends = client.status("/lab/backends").block();
            boolean ready = backends.path("queued").asInt(-1) == 0 && backends.path("backends").size() > 0;
            for (JsonNode backend : backends.path("backends")) {
                ready &= backend.path("active").asInt(-1) == 0 && "UP".equals(backend.path("health").asText());
            }
            if (ready && client.status("/lab/status").block().path("active").asInt(-1) == 0) return backends;
            Thread.sleep(50); // CLI thread, не event-loop и не scheduler измеряемой фазы.
        }
        throw new IllegalStateException("Lab is busy or not healthy; drain/reset before a run");
    }

    private static long delta(JsonNode after, JsonNode before, String field) { return after.path(field).asLong() - before.path(field).asLong(); }

    private static void writeJson(Path path, Object value) throws IOException {
        Files.writeString(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    }

    private static String sha(Path path) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[65536];
            int size;
            while ((size = input.read(buffer)) != -1) digest.update(buffer, 0, size);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static Map<String, String> sourceHashes() throws Exception {
        Map<String, String> hashes = new java.util.TreeMap<>();
        // Явный allowlist исходников/настроек, не сканируем .env/домашнюю папку.
        for (String root : List.of("src", "scripts")) {
            try (var paths = Files.walk(Path.of(root))) {
                for (Path path : paths.filter(Files::isRegularFile).sorted().toList()) hashes.put(path.toString(), sha(path));
            }
        }
        for (String file : List.of("build.gradle", "settings.gradle", "gradle.properties", "gradle/wrapper/gradle-wrapper.properties")) {
            hashes.put(file, sha(Path.of(file)));
        }
        return hashes;
    }

    private static String markdown(RunSummary summary) {
        StringBuilder output = new StringBuilder("# Локальный калибровочный прогон\n\n");
        output.append("Synthetic transport benchmark; не результат настоящей LLM. Measurement valid: ")
                .append(summary.measurementValid()).append(".\n\n");
        output.append("| Класс | Offered | HTTP 200 | Completed | G (SLO) | G/T, req/s | Offered SLO success |\n|---|---:|---:|---:|---:|---:|---:|\n");
        Map<String, RunSummary.Metrics> rows = new LinkedHashMap<>();
        rows.put("all", summary.overall()); rows.putAll(summary.byClass());
        rows.forEach((name, metrics) -> output.append(String.format(java.util.Locale.ROOT,
                "| %s | %d | %d | %d | %d | %.3f | %s |%n", name, metrics.offered(), metrics.http200(), metrics.completed(),
                metrics.sloSuccess(), metrics.cohortSloGoodputRps(), metrics.offeredSloSuccess() == null ? "N/A"
                        : String.format(java.util.Locale.ROOT, "%.1f%%", metrics.offeredSloSuccess() * 100))));
        output.append("\nOutcomes: ").append(summary.overall().outcomes()).append(". HTTP statuses: ").append(summary.overall().httpStatuses()).append(".\n");
        output.append("\nCompleted TTFT p95: ").append(summary.overall().completedTtftMs().p95()).append(" ms; samples: ")
                .append(summary.overall().completedTtftMs().samples()).append(".\n");
        output.append("\nDispatch lag max: ").append(summary.overall().dispatchLagMs().max()).append(" ms. Invalid reasons: ")
                .append(summary.invalidReasons()).append(".\n");
        return output.toString();
    }
}
