package dev.mycorrhiza.load;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Mono;

@Timeout(5)
class OpenLoopRunnerTest {
    @Test
    void sendsWithoutWaitingForCompletionAndIncludesTailBeyondArrivalWindow() throws Exception {
        var results = new OpenLoopRunner(8, 500).run(trace(), (request, origin) -> {
            long sent = System.nanoTime() - origin;
            return Mono.delay(Duration.ofMillis(350)).map(ignore -> success(request, sent, System.nanoTime() - origin));
        });
        assertThat(results).hasSize(3);
        assertThat(results).allSatisfy(r -> assertThat(r.outcome()).isEqualTo("completed"));
        // Последний уже отправлен, когда первый ещё не завершён: не closed loop.
        assertThat(results.getLast().sentNs()).isLessThan(results.getFirst().endedNs());
        assertThat(results.getLast().endedNs()).isGreaterThan(trace().windowMs() * 1_000_000);
    }

    @Test
    void exhaustedGeneratorCapacityDropsInsteadOfQueueing() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        var results = new OpenLoopRunner(1, 500).run(trace(), (request, origin) -> {
            calls.incrementAndGet();
            long sent = System.nanoTime() - origin;
            return Mono.delay(Duration.ofMillis(350)).map(ignore -> success(request, sent, System.nanoTime() - origin));
        });
        assertThat(calls).hasValue(1);
        assertThat(results).filteredOn(r -> r.outcome().equals("loadgen_capacity_drop")).hasSize(2);
        assertThat(RunSummary.from(trace(), results, 500, List.of()).measurementValid()).isFalse();
    }

    @Test
    void lateArrivalsAreNotReplayedAsCatchupBurst() throws Exception {
        var results = new OpenLoopRunner(8, 50).run(trace(), (request, origin) -> {
            long sent = System.nanoTime() - origin;
            // Намеренно испорченный callback. Только в тесте: блокирует dispatcher,
            // имитируя overload самого генератора или случайный blocking code.
            try { Thread.sleep(200); } catch (InterruptedException e) { throw new RuntimeException(e); }
            return Mono.just(success(request, sent, System.nanoTime() - origin));
        });
        assertThat(results).filteredOn(r -> r.outcome().equals("loadgen_late_drop")).hasSize(2);
        assertThat(RunSummary.from(trace(), results, 50, List.of()).measurementValid()).isFalse();
    }

    private static LoadTrace trace() {
        return new LoadTrace(1, "normal", "training", 101, 100, 1, 0, List.of(
                new LoadTrace.Request(0, 0, "short", 8, 500, 1000, 100),
                new LoadTrace.Request(1, 20_000_000, "short", 8, 500, 1000, 100),
                new LoadTrace.Request(2, 40_000_000, "short", 8, 500, 1000, 100)));
    }

    private static RequestResult success(LoadTrace.Request request, long sent, long ended) {
        return new RequestResult(request.id(), request.requestClass(), request.scheduledNs(), sent, ended,
                "completed", 200, sent + 1, 0, 1, true, true,
                request.ttftSloMs(), request.e2eTimeoutMs(), request.maxContentGapMs());
    }
}
