package dev.mycorrhiza.proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.mycorrhiza.LabProperties;
import dev.mycorrhiza.observability.StreamMetrics;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.test.StepVerifier;

/** Фиксируем опасные transport-контракты: сохранение JSON, границы ожидания и размера SSE. */
class StreamingProxyTransportTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void preservesFullContextExtraFieldsAndUnknownSseData() throws Exception {
        AtomicReference<String> received = new AtomicReference<>();
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((request, response) -> request.receive().aggregate().asString()
                        .flatMap(body -> {
                            received.set(body);
                            return response.header("Content-Type", "text/event-stream")
                                    .sendString(Flux.just("event: custom\nid: 7\ndata: {\"unknown\":\"сохранено\"}\n\n",
                                            "data: [DONE]\n\n")).then();
                        })).bindNow();
        try {
            var harness = harness(server, Duration.ofSeconds(2), Duration.ofSeconds(3), 65536);
            ObjectNode request = (ObjectNode) json.readTree("""
                    {"model":"fake","stream":true,"temperature":0.23,
                     "metadata":{"fact":"код: 7319"},
                     "messages":[{"role":"system","content":"Сохрани весь контекст"},
                                 {"role":"user","content":"Какой код?"}]}
                    """);
            StepVerifier.create(harness.proxy.forward(request))
                    .assertNext(event -> {
                        assertThat(event.event()).isEqualTo("custom");
                        assertThat(event.id()).isEqualTo("7");
                        assertThat(event.data()).isEqualTo("{\"unknown\":\"сохранено\"}");
                    }).assertNext(event -> assertThat(event.data()).isEqualTo("[DONE]"))
                    .expectComplete().verify(Duration.ofSeconds(4));
            assertThat(json.readTree(received.get())).isEqualTo((JsonNode) request);
            assertReleased(harness.metrics);
        } finally { server.disposeNow(); }
    }

    @Test
    void idleStreamTimesOutAndReleasesReservation() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((request, response) -> response.header("Content-Type", "text/event-stream")
                        .sendHeaders().then().then(Mono.never())).bindNow();
        try {
            var harness = harness(server, Duration.ofMillis(150), Duration.ofSeconds(3), 65536);
            StepVerifier.create(harness.proxy.forward(json.createObjectNode()))
                    .expectError(TimeoutException.class).verify(Duration.ofSeconds(3));
            assertReleased(harness.metrics);
        } finally { server.disposeNow(); }
    }

    @Test
    void totalDeadlineStopsStreamEvenIfEventsKeepArriving() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((request, response) -> response.header("Content-Type", "text/event-stream")
                        .sendString(Flux.interval(Duration.ofMillis(30)).map(i -> "data: fragment\n\n")))
                .bindNow();
        try {
            var harness = harness(server, Duration.ofSeconds(2), Duration.ofMillis(350), 65536);
            StepVerifier.create(harness.proxy.forward(json.createObjectNode()))
                    .expectNextCount(1).thenConsumeWhile(event -> true)
                    .expectError(TimeoutException.class).verify(Duration.ofSeconds(3));
            assertReleased(harness.metrics);
        } finally { server.disposeNow(); }
    }

    @Test
    void oversizedSseEventFailsInsteadOfAccumulatingUnboundedMemory() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((request, response) -> response.header("Content-Type", "text/event-stream")
                        .sendString(Mono.just("data: " + "x".repeat(1024) + "\n\n"))).bindNow();
        try {
            var harness = harness(server, Duration.ofSeconds(2), Duration.ofSeconds(3), 128);
            StepVerifier.create(harness.proxy.forward(json.createObjectNode()))
                    .expectError(DataBufferLimitException.class).verify(Duration.ofSeconds(3));
            assertReleased(harness.metrics);
        } finally { server.disposeNow(); }
    }

    private Harness harness(DisposableServer server, Duration idle, Duration total, int maxEventBytes) {
        String url = "http://127.0.0.1:" + server.port();
        LabProperties properties = new LabProperties(4,
                new LabProperties.Proxy(List.of(new LabProperties.Backend("test", URI.create(url), 4, "/lab/health")),
                        Duration.ofSeconds(1), idle, total, maxEventBytes, 4,
                        Duration.ofSeconds(1), 2, Duration.ofSeconds(1), Duration.ofMillis(500)),
                new LabProperties.Fake(Duration.ofMillis(10), Duration.ofMillis(10)));
        StreamMetrics metrics = new StreamMetrics(properties);
        WebClient client = WebClient.builder().baseUrl(url)
                .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(maxEventBytes)).build();
        BackendPool pool = new BackendPool(properties);
        pool.probeResult("test", 0, true);
        return new Harness(new StreamingProxy(client, properties, metrics, pool), metrics);
    }

    private static void assertReleased(StreamMetrics metrics) {
        // doFinally вызывается после terminal signal, поэтому даём cleanup завершиться.
        await().atMost(Duration.ofSeconds(1)).untilAsserted(() -> assertThat(metrics.snapshot().active()).isZero());
    }

    private record Harness(StreamingProxy proxy, StreamMetrics metrics) {}
}
