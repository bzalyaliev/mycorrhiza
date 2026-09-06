package dev.mycorrhiza.proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.mycorrhiza.LabProperties;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.web.server.ResponseStatusException;
import reactor.test.StepVerifier;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;

/** Чистая проверка scheduler: сеть не нужна, гонки cancel/lease проверяем отдельно. */
@Timeout(15)
class BackendPoolTest {
    @Test
    void leastInflightUsesBothBackendsAndNeverExceedsEachLimit() {
        BackendPool pool = pool(2, 4, Duration.ofSeconds(2));
        List<Hold> leases = new ArrayList<>();
        for (int i = 0; i < 4; i++) leases.add(hold(pool));
        assertThat(leases).extracting(l -> l.future.join().backend().id()).containsExactly("a", "b", "a", "b");
        assertThat(pool.snapshot().backends()).allSatisfy(b -> assertThat(b.active()).isEqualTo(2));
        // Освободили один slot на a: при следующем выборе у a меньше active.
        leases.getFirst().close();
        leases.add(hold(pool));
        assertThat(leases.getLast().future.join().backend().id()).isEqualTo("a");
        leases.forEach(Hold::close);
        drained(pool);
    }

    @Test
    void boundedQueueIsFifoAndRejectsOverflow() {
        BackendPool pool = pool(1, 2, Duration.ofSeconds(2));
        var a = hold(pool);
        var b = hold(pool);
        var first = hold(pool);
        var second = hold(pool);
        assertThat(pool.snapshot().queued()).isEqualTo(2);
        StepVerifier.create(pool.use(Set.of(), lease -> Flux.never())).expectErrorSatisfies(error ->
                assertThat(((ResponseStatusException) error).getStatusCode().value()).isEqualTo(429)).verify();
        a.close();
        assertThat(first.future).isCompleted();
        assertThat(second.future).isNotDone();
        first.close();
        assertThat(second.future).isCompleted();
        second.close();
        b.close();
        drained(pool);
    }

    @Test
    void cancellingQueuedRequestRemovesItAndDoesNotStealNextLease() {
        BackendPool pool = pool(1, 1, Duration.ofSeconds(2));
        var a = hold(pool);
        var b = hold(pool);
        var cancelled = hold(pool);
        cancelled.close();
        assertThat(pool.snapshot().queued()).isZero();
        var next = hold(pool);
        a.close();
        assertThat(next.future).isCompleted();
        next.close();
        b.close();
        assertThat(pool.snapshot().queueCancelled()).isEqualTo(1);
        drained(pool);
    }

    @Test
    void queueTimeoutRemovesWaiterWithoutStartingBackendWork() {
        BackendPool pool = pool(1, 1, Duration.ofMillis(50));
        var a = hold(pool);
        var b = hold(pool);
        StepVerifier.create(pool.use(Set.of(), lease -> Flux.never())).expectErrorSatisfies(error ->
                assertThat(((ResponseStatusException) error).getStatusCode().value()).isEqualTo(429)).verify();
        assertThat(pool.snapshot().queued()).isZero();
        assertThat(pool.snapshot().queueExpired()).isEqualTo(1);
        assertThat(pool.snapshot().admittedAttempts()).isEqualTo(2);
        a.close(); b.close();
        drained(pool);
    }

    @Test
    void unhealthyBackendsAreExcludedAndStaleProbeCannotUndoNewFailure() {
        BackendPool pool = pool(1, 1, Duration.ofSeconds(2));
        long stale = pool.healthVersion("a");
        pool.markUnavailable("a");
        pool.probeResult("a", stale, true);
        var lease = hold(pool);
        assertThat(lease.future.join().backend().id()).isEqualTo("b");
        pool.markUnavailable("b");
        StepVerifier.create(pool.use(Set.of(), value -> Flux.never())).expectErrorSatisfies(error ->
                assertThat(((ResponseStatusException) error).getStatusCode().value()).isEqualTo(503)).verify();
        pool.probeResult("a", pool.healthVersion("a"), true);
        var restored = hold(pool);
        assertThat(restored.future.join().backend().id()).isEqualTo("a");
        restored.close(); lease.close();
        drained(pool);
    }

    @Test
    void cancelRacingWithHandoffDoesNotLeakOrDoubleRelease() {
        BackendPool pool = pool(1, 1, Duration.ofSeconds(2));
        for (int i = 0; i < 300; i++) {
            var a = hold(pool);
            var b = hold(pool);
            var subscription = hold(pool);
            // Два независимых потока одновременно отменяют ожидание и выдают slot.
            CompletableFuture.allOf(CompletableFuture.runAsync(subscription::close),
                    CompletableFuture.runAsync(a::close)).join();
            b.close();
            drained(pool);
        }
        assertThat(pool.snapshot().backends()).allSatisfy(b -> assertThat(b.peak()).isEqualTo(1));
    }

    @Test
    void parallelBurstCannotOverbookSlots() {
        BackendPool pool = pool(2, 64, Duration.ofSeconds(3));
        var futures = java.util.stream.IntStream.range(0, 60)
                .mapToObj(i -> CompletableFuture.runAsync(() -> {
                    pool.use(Set.of(), lease -> Flux.just(lease.backend().id())).blockLast();
                })).toList();
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        assertThat(pool.snapshot().admittedAttempts()).isEqualTo(60);
        assertThat(pool.snapshot().backends()).allSatisfy(b -> assertThat(b.peak()).isLessThanOrEqualTo(2));
        drained(pool);
    }

    @Test
    void expiredRequestIsNotGrantedEvenIfTimerHasNotRunYet() {
        BackendPool pool = pool(1, 1, Duration.ofSeconds(2));
        var a = hold(pool);
        var b = hold(pool);
        AtomicBoolean expired = new AtomicBoolean();
        AtomicBoolean dispatched = new AtomicBoolean();
        StepVerifier.create(pool.use(Set.of(), expired::get, lease -> {
                    dispatched.set(true);
                    return Flux.just("unexpected work");
                }))
                .then(() -> { expired.set(true); a.close(); })
                .expectError(TimeoutException.class).verify();
        assertThat(dispatched).isFalse();
        assertThat(pool.snapshot().admittedAttempts()).isEqualTo(2);
        b.close();
        drained(pool);
    }

    private static BackendPool pool(int limit, int queue, Duration wait) {
        var settings = new LabProperties.Proxy(List.of(
                new LabProperties.Backend("a", URI.create("http://127.0.0.1:1"), limit, "/health"),
                new LabProperties.Backend("b", URI.create("http://127.0.0.1:2"), limit, "/health")),
                Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(5), 65536,
                queue, wait, 2, Duration.ofSeconds(1), Duration.ofMillis(100));
        BackendPool pool = new BackendPool(new LabProperties(128, settings,
                new LabProperties.Fake(Duration.ofMillis(1), Duration.ofMillis(1))));
        pool.probeResult("a", 0, true);
        pool.probeResult("b", 0, true);
        return pool;
    }

    private static void drained(BackendPool pool) {
        await().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(1)).untilAsserted(() -> {
            assertThat(pool.snapshot().queued()).isZero();
            assertThat(pool.snapshot().backends()).allSatisfy(b -> assertThat(b.active()).isZero());
        });
    }

    // Удерживаем ресурс ТАК ЖЕ, как production: внутри use. Наружу выходит
    // только тестовый handle отмены, а не ответственность за закрытие Lease.
    private static Hold hold(BackendPool pool) {
        CompletableFuture<BackendPool.Lease> future = new CompletableFuture<>();
        Disposable subscription = pool.use(Set.of(), lease -> {
            future.complete(lease);
            return Flux.never();
        }).subscribe(ignored -> {}, future::completeExceptionally);
        return new Hold(future, subscription);
    }

    private record Hold(CompletableFuture<BackendPool.Lease> future, Disposable subscription) {
        void close() { subscription.dispose(); }
    }
}
