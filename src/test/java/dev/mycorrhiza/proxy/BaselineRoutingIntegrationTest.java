package dev.mycorrhiza.proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.mycorrhiza.LabProperties;
import dev.mycorrhiza.observability.StreamMetrics;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.Connection;
import reactor.netty.http.server.HttpServer;
import reactor.netty.resources.ConnectionProvider;
import reactor.test.StepVerifier;

/**
 * Два управляемых HTTP backend, настоящий WebClient и тот же pool, что в lab.
 * Служебные счётчики tests не подменяют scheduler. block допустим лишь на JUnit-потоке.
 */
@Timeout(15)
class BaselineRoutingIntegrationTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration SECOND = Duration.ofSeconds(1);

    @Test
    void sequentialRequestsUseBothBackendsWithIdenticalOriginalJson() throws Exception {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofSeconds(2))) {
            ObjectNode request = (ObjectNode) JSON.readTree("""
                    {"model":"same-model","stream":true,"temperature":0.4,
                     "messages":[{"role":"user","content":"Не теряй код 7319"}],"metadata":{"a":1}}
                    """);
            assertThat(h.proxy.forward(request).collectList().block()).hasSize(2);
            assertThat(h.proxy.forward(request).collectList().block()).hasSize(2);
            assertThat(h.a.posts.get()).isEqualTo(1);
            assertThat(h.b.posts.get()).isEqualTo(1);
            assertThat(JSON.readTree(h.a.body.get())).isEqualTo(request);
            assertThat(JSON.readTree(h.b.body.get())).isEqualTo(request);
            assertThat(h.pool.snapshot().retries()).isZero();
        }
    }

    @Test
    void failureBeforeSseRetriesOnceOnOtherBackendAndReleasesFirstSlot() {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofSeconds(2))) {
            h.a.mode.set("503");
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode()))
                    .expectNextCount(2).verifyComplete();
            assertThat(h.a.posts.get()).isEqualTo(1);
            assertThat(h.b.posts.get()).isEqualTo(1);
            assertThat(h.pool.snapshot().retries()).isEqualTo(1);
            assertThat(h.pool.snapshot().backends().getFirst().health()).isEqualTo("DOWN");
            assertThat(h.metrics.snapshot().started()).isEqualTo(1);
            assertThat(h.metrics.snapshot().completed()).isEqualTo(1);
        }
    }

    @Test
    void twoFailingBackendsDoNotCreateRetryStorm() {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofSeconds(2))) {
            h.a.mode.set("503"); h.b.mode.set("503");
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode()))
                    .expectError(WebClientResponseException.ServiceUnavailable.class).verify();
            assertThat(h.a.posts.get()).isEqualTo(1);
            assertThat(h.b.posts.get()).isEqualTo(1);
            assertThat(h.pool.snapshot().retries()).isEqualTo(1);
        }
    }

    @Test
    void upstream429CanUseOtherBackendButDoesNotReplayOnSameOne() {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofSeconds(2))) {
            h.a.mode.set("429");
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode())).expectNextCount(2).verifyComplete();
            assertThat(h.a.posts.get()).isEqualTo(1);
            assertThat(h.b.posts.get()).isEqualTo(1);
            assertThat(h.pool.snapshot().backends().getFirst().health()).isEqualTo("UP");
        }
    }

    @Test
    void invalidUpstreamRequestIsNotRetried() {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofSeconds(2))) {
            h.a.mode.set("400");
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode()))
                    .expectError(WebClientResponseException.BadRequest.class).verify();
            assertThat(h.a.posts.get()).isEqualTo(1);
            assertThat(h.b.posts.get()).isZero();
        }
    }

    @Test
    void evenRoleOnlyEventForbidsRetryAndMissingDoneIsFailure() {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofSeconds(2))) {
            h.a.mode.set("role-eof");
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode()))
                    .assertNext(event -> assertThat(event.data()).contains("role"))
                    .expectErrorSatisfies(error -> assertThat(((ResponseStatusException) error)
                            .getStatusCode().value()).isEqualTo(502)).verify();
            assertThat(h.b.posts.get()).isZero();
            assertThat(h.pool.snapshot().retries()).isZero();
            assertThat(h.metrics.snapshot().completed()).isZero();
        }
    }

    @Test
    void contentThenSilenceTimesOutWithoutSecondGeneration() {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofMillis(200))) {
            h.a.mode.set("partial");
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode()))
                    .expectNextCount(1).expectError(TimeoutException.class).verify(Duration.ofSeconds(3));
            assertThat(h.b.posts.get()).isZero();
        }
    }

    @Test
    void retryKeepsOriginalTotalDeadline() {
        try (var h = new Harness(Duration.ofMillis(600), Duration.ofSeconds(2))) {
            h.a.mode.set("delayed-503");
            h.b.mode.set("silent");
            long start = System.nanoTime();
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode()))
                    .expectError(TimeoutException.class).verify(Duration.ofSeconds(2));
            long millis = Duration.ofNanos(System.nanoTime() - start).toMillis();
            // Первая попытка тратит 350 ms. Новый бюджет на второй дал бы ~950 ms.
            assertThat(millis).isBetween(500L, 850L);
            assertThat(h.b.posts.get()).isEqualTo(1);
            assertThat(h.pool.snapshot().retries()).isEqualTo(1);
        }
    }

    @Test
    void totalDeadlineIncludesQueueAndNeverStartsAnExpiredRequest() {
        try (var h = new Harness(Duration.ofMillis(200), Duration.ofSeconds(2))) {
            var occupyA = h.pool.use(Set.of(), lease -> Flux.never()).subscribe();
            var occupyB = h.pool.use(Set.of(), lease -> Flux.never()).subscribe();
            try {
                StepVerifier.create(h.proxy.forward(JSON.createObjectNode()))
                        .expectError(TimeoutException.class).verify(Duration.ofSeconds(2));
                // takeUntilOther может доставить error раньше, чем вернётся
                // upstream cancel. Ждём cleanup, не предполагаем синхронный HTTP.
                await().atMost(SECOND).untilAsserted(() -> assertThat(h.pool.snapshot().queued()).isZero());
                assertThat(h.a.posts.get() + h.b.posts.get()).isZero();
            } finally { occupyA.dispose(); occupyB.dispose(); }
        }
    }

    @Test
    void healthProbeDetectsStoppedServerAndRecovery() {
        try (var h = new Harness(Duration.ofSeconds(4), Duration.ofSeconds(2))) {
            h.monitor.start();
            h.a.stop(); // Закрываем listener И keep-alive connections своего сервера.
            await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                    assertThat(h.pool.snapshot().backends().getFirst().health())
                            .as("health after stop; a probes=%s, b probes=%s, open=%s", h.a.probes, h.b.probes,
                                    h.a.accepted.stream().filter(c -> c.channel().isActive()).count()).isEqualTo("DOWN"));
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode())).expectNextCount(2).verifyComplete();
            assertThat(h.b.posts.get()).isEqualTo(1);
            h.a.restart();
            await().atMost(Duration.ofSeconds(3)).until(() ->
                    h.pool.snapshot().backends().getFirst().health().equals("UP"));
            StepVerifier.create(h.proxy.forward(JSON.createObjectNode())).expectNextCount(2).verifyComplete();
            assertThat(h.a.posts.get()).isEqualTo(1);
        }
    }

    private static final class Harness implements AutoCloseable {
        final Backend a = new Backend("a");
        final Backend b = new Backend("b");
        final BackendPool pool;
        final BackendHealthMonitor monitor;
        final StreamMetrics metrics;
        final StreamingProxy proxy;
        final ConnectionProvider connections;

        Harness(Duration total, Duration idle) {
            var settings = new LabProperties.Proxy(List.of(a.config(), b.config()), SECOND, idle,
                    total, 65536, 2, Duration.ofSeconds(3), 2, Duration.ofMillis(100), SECOND);
            var properties = new LabProperties(16, settings, new LabProperties.Fake(SECOND, SECOND));
            var config = new UpstreamConfiguration();
            connections = config.upstreamConnections(properties);
            var client = config.upstreamClient(properties, connections);
            pool = new BackendPool(properties);
            metrics = new StreamMetrics(properties);
            proxy = new StreamingProxy(client, properties, metrics, pool);
            monitor = new BackendHealthMonitor(client, pool, properties);
            // До первого успешного probe UNKNOWN не считается готовностью.
            assertThat(pool.hasAlternative(Set.of())).isFalse();
            monitor.checkOnce().block(Duration.ofSeconds(3));
            assertThat(pool.snapshot().backends()).allSatisfy(state -> assertThat(state.health()).isEqualTo("UP"));
        }

        @Override
        public void close() {
            monitor.stop();
            try {
                await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                    assertThat(pool.snapshot().queued()).isZero();
                    assertThat(pool.snapshot().backends()).allSatisfy(state -> assertThat(state.active()).isZero());
                    var m = metrics.snapshot();
                    assertThat(m.active()).isZero();
                    assertThat(m.started()).isEqualTo(m.completed() + m.cancelled() + m.failed());
                });
            } finally {
                connections.disposeLater().block(Duration.ofSeconds(2));
                a.stop(); b.stop();
            }
        }
    }

    private static final class Backend {
        final String id;
        final AtomicReference<String> mode = new AtomicReference<>("ok");
        final AtomicReference<String> body = new AtomicReference<>();
        final AtomicInteger posts = new AtomicInteger();
        final AtomicInteger probes = new AtomicInteger();
        final Set<Connection> accepted = java.util.concurrent.ConcurrentHashMap.newKeySet();
        DisposableServer server;
        int port;
        volatile boolean stopped;

        Backend(String id) { this.id = id; restart(); }

        void restart() {
            stopped = false;
            server = HttpServer.create().host("127.0.0.1").port(port)
                    .doOnConnection(connection -> accepted.add(connection)).handle((request, response) -> {
                request.withConnection(accepted::add);
                // Connection мог быть принят listener непосредственно перед
                // stop, но его callback пришёл уже после закрытия snapshots.
                // У настоящего умершего процесса такие запросы не обслуживаются.
                if (stopped) {
                    request.withConnection(connection -> connection.channel().close());
                    return Mono.empty();
                }
                if (request.uri().equals("/health")) { probes.incrementAndGet(); return response.status(200).send(); }
                return request.receive().aggregate().asString().flatMap(input -> {
                    body.set(input);
                    posts.incrementAndGet();
                    return switch (mode.get()) {
                        case "503", "429", "400" -> response.status(Integer.parseInt(mode.get()))
                                .header("Retry-After", "10").sendString(Mono.just("{}" )).then();
                        case "delayed-503" -> Mono.delay(Duration.ofMillis(350)).then(Mono.defer(() ->
                                response.status(503).sendString(Mono.just("{}")).then()));
                        case "silent" -> response.header("Content-Type", "text/event-stream")
                                .sendHeaders().then().then(Mono.never());
                        case "partial" -> response.header("Content-Type", "text/event-stream")
                                .sendString(Flux.concat(Mono.just("data: {\"content\":\"first\"}\n\n"), Mono.never())).then();
                        case "role-eof" -> response.header("Content-Type", "text/event-stream")
                                .sendString(Mono.just("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")).then();
                        default -> response.header("Content-Type", "text/event-stream").sendString(Flux.just(
                                "data: {\"backend\":\"" + id + "\"}\n\n", "data: [DONE]\n\n")).then();
                    };
                });
            }).bindNow();
            port = server.port();
        }

        void stop() {
            stopped = true;
            // dispose listener сам по себе не имитирует crash: открытые
            // keep-alive соединения способны продолжить отвечать на probes.
            server.disposeNow();
            accepted.forEach(connection -> connection.channel().close().syncUninterruptibly());
            accepted.clear();
        }

        LabProperties.Backend config() {
            return new LabProperties.Backend(id, URI.create("http://127.0.0.1:" + port), 1, "/health");
        }
    }
}
