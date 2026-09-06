package dev.mycorrhiza.load;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiFunction;
import java.util.stream.IntStream;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Mono;

/**
 * Планировщик живёт на main/JUnit-потоке, НЕ на серверном Netty event-loop.
 * Он ждёт только заранее заданное время отправки, никогда не ждёт ответ перед
 * следующей отправкой. Это устраняет coordinated omission закрытого цикла.
 */
public final class OpenLoopRunner {
    private final int maxInFlight;
    private final long maxDispatchLagMs;

    public OpenLoopRunner(int maxInFlight, long maxDispatchLagMs) {
        if (maxInFlight < 1 || maxInFlight > 1024 || maxDispatchLagMs < 1 || maxDispatchLagMs > 5000) {
            throw new IllegalArgumentException("Invalid loadgen limits");
        }
        this.maxInFlight = maxInFlight;
        this.maxDispatchLagMs = maxDispatchLagMs;
    }

    public List<RequestResult> run(LoadTrace trace, BiFunction<LoadTrace.Request, Long, Mono<RequestResult>> exchange)
            throws InterruptedException {
        var results = new AtomicReferenceArray<RequestResult>(trace.requests().size());
        CountDownLatch finished = new CountDownLatch(trace.requests().size());
        Semaphore capacity = new Semaphore(maxInFlight);
        Disposable.Composite subscriptions = Disposables.composite();
        long origin = System.nanoTime();
        try {
            for (LoadTrace.Request request : trace.requests()) {
                waitUntil(origin, request.scheduledNs());
                long now = System.nanoTime() - origin;
                if (now - request.scheduledNs() > maxDispatchLagMs * 1_000_000) {
                    // Не «догоняем» опоздавшие arrivals пачкой: это другая нагрузка.
                    // Пропуск остаётся в offered denominator и инвалидирует прогон.
                    finish(results, finished, RequestResult.dropped(request, now, "loadgen_late_drop"));
                } else if (!capacity.tryAcquire()) {
                    // tryAcquire, НЕ acquire: запрет собственной скрытой очереди.
                    finish(results, finished, RequestResult.dropped(request, now, "loadgen_capacity_drop"));
                } else {
                    // subscribe здесь уместен: runner — владелец независимых HTTP
                    // клиентов, а не обработчик server request. Все подписки собраны
                    // в Composite и отменятся при аварии/остановке самого runner.
                    try {
                        var subscription = exchange.apply(request, origin).subscribe(
                                result -> finishActive(results, finished, capacity, result),
                                error -> finishActive(results, finished, capacity,
                                        RequestResult.dropped(request, System.nanoTime() - origin, "loadgen_error")),
                                () -> {
                                    if (results.get(request.id()) == null) finishActive(results, finished, capacity,
                                            RequestResult.dropped(request, System.nanoTime() - origin, "loadgen_empty_result"));
                                });
                        subscriptions.add(subscription);
                    } catch (RuntimeException error) {
                        finishActive(results, finished, capacity,
                                RequestResult.dropped(request, System.nanoTime() - origin, "loadgen_error"));
                    }
                }
            }
            // G/T использует ВСЁ окно arrivals, даже если последняя генерация
            // закончилась раньше его границы. После T ждём и длинный хвост когорты.
            waitUntil(origin, trace.windowMs() * 1_000_000);
            long followUpMs = trace.requests().stream().mapToLong(LoadTrace.Request::e2eTimeoutMs).max().orElse(0);
            if (!finished.await(followUpMs + maxDispatchLagMs + 2000, TimeUnit.MILLISECONDS)) {
                subscriptions.dispose();
                for (var request : trace.requests()) {
                    finish(results, finished, RequestResult.dropped(request, System.nanoTime() - origin, "loadgen_followup_timeout"));
                }
            }
            return IntStream.range(0, results.length()).mapToObj(results::get).toList();
        } finally {
            subscriptions.dispose();
        }
    }

    private static void finishActive(AtomicReferenceArray<RequestResult> results, CountDownLatch finished,
                                     Semaphore capacity, RequestResult result) {
        // CAS гарантирует ровно одну строку и одно освобождение при гонке
        // onNext/terminal signal. Ответы могут приходить на разных event-loop.
        if (results.compareAndSet(result.id(), null, result)) {
            capacity.release();
            finished.countDown();
        }
    }

    private static void finish(AtomicReferenceArray<RequestResult> results, CountDownLatch finished, RequestResult result) {
        if (results.compareAndSet(result.id(), null, result)) finished.countDown();
    }

    private static void waitUntil(long origin, long offset) throws InterruptedException {
        long remaining;
        while ((remaining = offset - (System.nanoTime() - origin)) > 0) {
            if (Thread.interrupted()) throw new InterruptedException("Loadgen interrupted");
            // park может вернуться раньше (spurious wakeup), поэтому условие
            // проверяется циклом по монотонным часам. Здесь допустимо ждать:
            // это выделенный scheduler CLI, не reactive HTTP worker.
            LockSupport.parkNanos(remaining);
        }
    }
}
