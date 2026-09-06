package dev.mycorrhiza;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.mycorrhiza.observability.StreamMetrics;
import dev.mycorrhiza.proxy.BackendPool;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.reactive.context.ReactiveWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * Проверяем не mock-цепочку Reactor, а клиент -> HTTP proxy -> HTTP fake.
 * Оба сервера используют случайные порты: тест не зависит от запущенной лаборатории.
 * Блокирующее чтение допустимо здесь, на JUnit-потоке, но не в production event-loop.
 */
@Timeout(20)
class StreamingSliceIntegrationTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static ConfigurableApplicationContext fake;
    private static ConfigurableApplicationContext proxy;
    private static StreamMetrics fakeMetrics;
    private static StreamMetrics proxyMetrics;
    private static String fakeUrl;
    private static String proxyUrl;
    private static HttpClient client;

    @BeforeAll
    static void startServers() {
        fake = start("fake", "--lab.max-concurrent-streams=8",
                "--lab.fake.prefill-delay=100ms", "--lab.fake.chunk-delay=60ms");
        fakeUrl = url(fake);
        try {
            proxy = start("proxy", "--lab.max-concurrent-streams=16",
                    "--lab.proxy.queue-timeout=2s",
                    "--lab.proxy.backends[0].id=test-fake", "--lab.proxy.backends[0].base-url=" + fakeUrl,
                    "--lab.proxy.backends[0].max-concurrent=8", "--lab.proxy.backends[0].health-path=/lab/health");
            proxyUrl = url(proxy);
            fakeMetrics = fake.getBean(StreamMetrics.class);
            proxyMetrics = proxy.getBean(StreamMetrics.class);
            client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
            await().atMost(Duration.ofSeconds(4)).until(() -> proxy.getBean(BackendPool.class)
                    .snapshot().backends().stream().allMatch(b -> b.health().equals("UP")));
        } catch (RuntimeException error) {
            fake.close();
            throw error;
        }
    }

    @AfterEach
    void allReservationsAreReleased() {
        await().atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
            assertDrained(fakeMetrics);
            assertDrained(proxyMetrics);
            assertThat(proxy.getBean(BackendPool.class).snapshot().queued()).isZero();
            assertThat(proxy.getBean(BackendPool.class).snapshot().backends()).allSatisfy(b -> assertThat(b.active()).isZero());
        });
    }

    @AfterAll
    static void stopServers() {
        if (client != null) client.close();
        if (proxy != null) proxy.close();
        if (fake != null) fake.close();
    }

    @Test
    void firstContentArrivesWhileBackendIsStillGenerating() throws Exception {
        long completedBefore = fakeMetrics.snapshot().completed();
        HttpResponse<InputStream> response = client.send(request(proxyUrl, 12), HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type").orElse("")).startsWith("text/event-stream");
        int contentCount = 0;
        boolean done = false;
        try (var reader = reader(response.body())) {
            String data;
            while ((data = nextData(reader)) != null) {
                if (data.equals("[DONE]")) { done = true; break; }
                String content = JSON.readTree(data).path("choices").path(0).path("delta").path("content").asText("");
                if (!content.isEmpty() && ++contentCount == 1) {
                    // Это сильнее проверки «запрос был быстрый»: первый полезный
                    // fragment уже у клиента, а полный ответ ещё НЕ создан backend.
                    assertThat(fakeMetrics.snapshot().active()).isEqualTo(1);
                    assertThat(fakeMetrics.snapshot().completed()).isEqualTo(completedBefore);
                }
            }
        }
        assertThat(contentCount).isEqualTo(12);
        assertThat(done).isTrue();
    }

    @Test
    void closingClientBodyCancelsUpstreamAndStopsGeneration() throws Exception {
        long fakeCancelled = fakeMetrics.snapshot().cancelled();
        long proxyCancelled = proxyMetrics.snapshot().cancelled();
        HttpResponse<InputStream> response = client.send(request(proxyUrl, 1024), HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);
        try (var reader = reader(response.body())) {
            int contentCount = 0;
            String data;
            while (contentCount < 3 && (data = nextData(reader)) != null) {
                if (JSON.readTree(data).path("choices").path(0).path("delta").has("content")) contentCount++;
            }
            assertThat(contentCount).isEqualTo(3);
            // Закрытие InputStream — настоящий disconnect JDK HTTP-клиента.
        }
        await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(fakeMetrics.snapshot().cancelled()).isEqualTo(fakeCancelled + 1);
            assertThat(proxyMetrics.snapshot().cancelled()).isEqualTo(proxyCancelled + 1);
            assertThat(fakeMetrics.snapshot().active()).isZero();
        });
        long stoppedAt = fakeMetrics.snapshot().emittedEvents();
        // Проверяем не только active=0: генератор не продолжает выдавать события в фоне.
        await().during(Duration.ofMillis(250)).atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> assertThat(fakeMetrics.snapshot().emittedEvents()).isEqualTo(stoppedAt));
    }

    @Test
    void eightConcurrentStreamsCompleteWithoutMixingResponses() {
        List<CompletableFuture<HttpResponse<String>>> futures = IntStream.range(0, 8)
                .mapToObj(index -> client.sendAsync(request(proxyUrl, 8), HttpResponse.BodyHandlers.ofString()))
                .toList();
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        List<String> ids = new ArrayList<>();
        for (var future : futures) {
            HttpResponse<String> response = future.join();
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("data:[DONE]");
            List<String> streamIds = response.body().lines()
                    .filter(line -> line.startsWith("data:{"))
                    .map(line -> {
                        try { return JSON.readTree(line.substring(5)).path("id").asText(); }
                        catch (Exception error) { throw new AssertionError(error); }
                    }).distinct().toList();
            assertThat(streamIds).hasSize(1);
            ids.add(streamIds.getFirst());
        }
        assertThat(ids).doesNotHaveDuplicates();
        assertThat(fakeMetrics.snapshot().peak()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void upstreamCapacityRejectionKeeps429AndRetryAfter() throws Exception {
        List<InputStream> occupied = new ArrayList<>();
        try {
            // Занимаем все fake-slots напрямую; proxy при этом остаётся свободным.
            for (int i = 0; i < 8; i++) {
                var response = client.send(request(fakeUrl, 1024), HttpResponse.BodyHandlers.ofInputStream());
                occupied.add(response.body());
                assertThat(response.statusCode()).isEqualTo(200);
            }
            assertThat(fakeMetrics.snapshot().active()).isEqualTo(8);
            var response = client.send(request(proxyUrl, 8), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(429);
            assertThat(response.headers().firstValue("Retry-After")).contains("1");
            assertThat(JSON.readTree(response.body()).path("error").path("status").asInt()).isEqualTo(429);
        } finally {
            for (InputStream body : occupied) body.close();
        }
    }

    @Test
    void cancellingHttpRequestWhileQueuedDoesNotStartAnotherGeneration() throws Exception {
        List<InputStream> occupied = new ArrayList<>();
        CompletableFuture<HttpResponse<String>> pending = null;
        BackendPool pool = proxy.getBean(BackendPool.class);
        try {
            for (int i = 0; i < 8; i++) {
                var response = client.send(request(proxyUrl, 1024), HttpResponse.BodyHandlers.ofInputStream());
                occupied.add(response.body());
                assertThat(response.statusCode()).isEqualTo(200);
            }
            long started = fakeMetrics.snapshot().started();
            pending = client.sendAsync(request(proxyUrl, 8), HttpResponse.BodyHandlers.ofString());
            await().atMost(Duration.ofSeconds(1)).until(() -> pool.snapshot().queued() == 1);
            // Headers ещё не получены: отменяем именно ожидающий HTTP-запрос.
            pending.cancel(true);
            await().atMost(Duration.ofSeconds(1)).until(() -> pool.snapshot().queued() == 0);
            assertThat(fakeMetrics.snapshot().started()).isEqualTo(started);
        } finally {
            if (pending != null) pending.cancel(true);
            for (InputStream body : occupied) body.close();
        }
    }

    @Test
    void invalidRequestDoesNotStartUpstreamWork() throws Exception {
        long started = fakeMetrics.snapshot().started();
        HttpRequest invalid = HttpRequest.newBuilder(URI.create(proxyUrl + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"model\":\"fake-llm\",\"stream\":false,\"messages\":[]}"))
                .build();
        var response = client.send(invalid, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(fakeMetrics.snapshot().started()).isEqualTo(started);
    }

    private static ConfigurableApplicationContext start(String profile, String... overrides) {
        List<String> args = new ArrayList<>(List.of("--server.port=0", "--server.address=127.0.0.1",
                "--logging.level.root=WARN", "--spring.main.banner-mode=off"));
        args.addAll(List.of(overrides));
        return new SpringApplicationBuilder(LabApplication.class).web(WebApplicationType.REACTIVE)
                .profiles(profile).registerShutdownHook(false).run(args.toArray(String[]::new));
    }

    private static String url(ConfigurableApplicationContext context) {
        return "http://127.0.0.1:" + ((ReactiveWebServerApplicationContext) context).getWebServer().getPort();
    }

    private static HttpRequest request(String baseUrl, int chunks) {
        return HttpRequest.newBuilder(URI.create(baseUrl + "/v1/chat/completions"))
                .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                .header("Accept", "text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"model":"fake-llm","stream":true,"max_tokens":%d,
                         "messages":[{"role":"user","content":"тест"}]}
                        """.formatted(chunks))).build();
    }

    private static BufferedReader reader(InputStream body) {
        return new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8));
    }

    private static String nextData(BufferedReader reader) throws Exception {
        StringBuilder data = new StringBuilder();
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.isEmpty() && !data.isEmpty()) return data.toString();
            if (line.startsWith("data:")) {
                if (!data.isEmpty()) data.append('\n');
                String value = line.substring(5);
                data.append(value.startsWith(" ") ? value.substring(1) : value);
            }
        }
        return null;
    }

    private static void assertDrained(StreamMetrics metrics) {
        StreamMetrics.Snapshot snapshot = metrics.snapshot();
        assertThat(snapshot.active()).isZero();
        assertThat(snapshot.started()).isEqualTo(snapshot.completed() + snapshot.cancelled() + snapshot.failed());
    }
}
