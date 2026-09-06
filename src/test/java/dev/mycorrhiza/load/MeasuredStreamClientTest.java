package dev.mycorrhiza.load;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

/** Реальные HTTP/SSE, не mock timestamps. Проверяем именно наблюдение клиента. */
@Timeout(8)
class MeasuredStreamClientTest {
    private static final String ROLE = "data: {\"id\":\"a\",\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n";
    private static final String CONTENT = "data: {\"id\":\"a\",\"choices\":[{\"delta\":{\"content\":\"текст\"}}]}\n\n";
    private static final String FINISH = "data: {\"id\":\"a\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n";
    private static final String DONE = "data: [DONE]\n\n";

    @Test
    void roleDoesNotEndTtftAndCompletedRequiresContentFinishAndDone() {
        try (var h = new Harness(Flux.concat(Mono.just(ROLE), Mono.delay(Duration.ofMillis(150)).map(i -> CONTENT),
                Flux.just(FINISH, DONE)))) {
            var result = h.measure(3000, 500);
            assertThat(result.outcome()).isEqualTo("completed");
            assertThat(result.contentEvents()).isEqualTo(1);
            assertThat(result.ttftNs()).isGreaterThanOrEqualTo(130_000_000);
            assertThat(result.sloSuccess()).isTrue();
        }
    }

    @Test
    void missingDoneCannotCountAsCompleted() {
        try (var h = new Harness(Flux.just(CONTENT, FINISH))) {
            assertThat(h.measure(3000, 500).outcome()).isEqualTo("incomplete");
        }
    }

    @Test
    void roleAndDoneWithoutTextCannotCountAsSuccess() {
        try (var h = new Harness(Flux.just(ROLE, FINISH, DONE))) {
            var result = h.measure(3000, 500);
            assertThat(result.outcome()).isEqualTo("incomplete");
            assertThat(result.firstContentNs()).isNull();
            assertThat(result.sloSuccess()).isFalse();
        }
    }

    @Test
    void malformedOrMixedStreamIsProtocolError() {
        try (var h = new Harness(Flux.just(CONTENT, CONTENT.replace("\"a\"", "\"b\""), FINISH, DONE))) {
            assertThat(h.measure(3000, 500).outcome()).isEqualTo("protocol_error");
        }
        try (var h = new Harness(Flux.just("data: not-json\n\n", DONE))) {
            assertThat(h.measure(3000, 500).outcome()).isEqualTo("protocol_error");
        }
    }

    @Test
    void oversizedEventIsBoundedAndFails() {
        try (var h = new Harness(Flux.just("data: " + "x".repeat(70_000) + "\n\n"))) {
            assertThat(h.measure(3000, 500).outcome()).isEqualTo("protocol_error");
        }
    }

    @Test
    void timeoutCancelsHangingResponseBodyAfterHeaders() {
        AtomicBoolean cancelled = new AtomicBoolean();
        try (var h = new Harness(Flux.concat(Mono.just(CONTENT), Mono.<String>never())
                .doFinally(signal -> cancelled.set(signal == SignalType.CANCEL)))) {
            var result = h.measure(500, 100);
            assertThat(result.outcome()).isEqualTo("e2e_timeout");
            assertThat(result.sloSuccess()).isFalse();
            await().atMost(Duration.ofSeconds(2)).untilTrue(cancelled);
        }
    }

    @Test
    void measuresContentGapNotTokenLatency() {
        try (var h = new Harness(Flux.just(CONTENT, CONTENT, FINISH, DONE).delayElements(Duration.ofMillis(60)))) {
            var result = h.measure(3000, 10);
            assertThat(result.outcome()).isEqualTo("completed");
            assertThat(result.contentEvents()).isEqualTo(2);
            assertThat(result.maxContentGapNs()).isGreaterThan(40_000_000);
            assertThat(result.sloSuccess()).isFalse();
        }
    }

    @Test
    void httpRejectionIsRecordedWithoutRetry() {
        AtomicInteger calls = new AtomicInteger();
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0).handle((request, response) -> {
            calls.incrementAndGet();
            return response.status(429).sendString(Mono.just("{}"));
        }).bindNow();
        try (var client = new MeasuredStreamClient(URI.create("http://127.0.0.1:" + server.port()), 2)) {
            var result = client.measure(profile(3000, 500), System.nanoTime()).block();
            assertThat(result.outcome()).isEqualTo("http_error");
            assertThat(result.httpStatus()).isEqualTo(429);
            assertThat(result.firstContentNs()).isNull();
            assertThat(calls).hasValue(1);
        } finally { server.disposeNow(); }
    }

    private static LoadTrace.Request profile(long e2eMs, long gapMs) {
        return new LoadTrace.Request(0, 0, "short", 8, e2eMs, e2eMs, gapMs);
    }

    private static final class Harness implements AutoCloseable {
        final DisposableServer server;
        final MeasuredStreamClient client;
        Harness(Flux<String> events) {
            server = HttpServer.create().host("127.0.0.1").port(0).handle((request, response) ->
                    response.header("Content-Type", "text/event-stream").sendString(events)).bindNow();
            client = new MeasuredStreamClient(URI.create("http://127.0.0.1:" + server.port()), 4);
        }
        RequestResult measure(long e2eMs, long gapMs) { return client.measure(profile(e2eMs, gapMs), System.nanoTime()).block(); }
        public void close() { client.close(); server.disposeNow(); }
    }
}
