package dev.mycorrhiza.proxy;

import dev.mycorrhiza.LabProperties;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.BooleanSupplier;
import java.util.concurrent.TimeoutException;
import org.reactivestreams.Publisher;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.publisher.Flux;

/**
 * Текущая политика: least-in-flight + атомарное резервирование + короткая общая FIFO-очередь.
 * Здесь только локальное состояние одного proxy JVM; для нескольких реплик нужен
 * другой механизм учёта. Это НЕ предсказатель стоимости запроса.
 */
@Component
@Profile("proxy")
public class BackendPool {
    private final LabProperties.Proxy settings;
    private final List<State> backends;
    private final ArrayDeque<Waiter> queue = new ArrayDeque<>();
    private int cursor;
    private long admitted, rejected, queueExpired, queueCancelled, retries;

    public BackendPool(LabProperties properties) {
        settings = properties.proxy();
        backends = settings.backends().stream().map(State::new).toList();
    }

    public <T> Flux<T> use(Set<String> excluded, Function<Lease, Publisher<T>> operation) {
        return use(excluded, () -> false, operation);
    }

    public <T> Flux<T> use(Set<String> excluded, BooleanSupplier expired, Function<Lease, Publisher<T>> operation) {
        // Владельцем slot является Waiter, созданный СИНХРОННО до ожидания.
        // Даже если cancel совпадёт с onNext(lease) и значение не дойдёт до
        // operation, внешний using закроет Waiter и его уже выделенный slot.
        // Передавать голый Mono<Lease> без такого scope опасно: subscriber может
        // отбросить ресурс в гонке между cancel и доставкой onNext.
        return Flux.using(() -> new Waiter(Set.copyOf(excluded), expired),
                waiter -> acquire(waiter).flatMapMany(lease -> expired.getAsBoolean()
                        ? Flux.error(new TimeoutException("Request deadline expired before dispatch"))
                        : Flux.from(operation.apply(lease))), this::cancel, true);
    }

    private Mono<Lease> acquire(Waiter waiter) {
        // Mono.create превращает «позже выдадим slot через callback» в Mono<Lease>.
        // В очереди лежит маленький Waiter, а не заблокированный Java-поток.
        return Mono.<Lease>create(sink -> {
            Set<String> excluded = waiter.excluded;
            // Регистрируем до enqueue: клиент мог уйти ещё во время подписки.
            sink.onCancel(() -> cancel(waiter));
            List<Runnable> signals = new ArrayList<>();
            synchronized (this) {
                if (waiter.cancelled) return;
                waiter.sink = sink;
                State selected = queue.isEmpty() ? select(excluded) : null;
                if (waiter.expired.getAsBoolean()) {
                    signals.add(() -> sink.error(new TimeoutException("Request deadline expired in admission")));
                } else if (!hasHealthy(excluded)) {
                    rejected++;
                    signals.add(() -> sink.error(unavailable()));
                } else if (selected != null) {
                    grant(waiter, selected, signals);
                } else if (queue.size() >= settings.queueCapacity()) {
                    rejected++;
                    signals.add(() -> sink.error(overloaded("Admission queue is full")));
                } else {
                    queue.addLast(waiter);
                }
            }
            // Нельзя вызывать sink.success под lock: callback может синхронно
            // запустить downstream, включая сеть или повторный вход в scheduler.
            signals.forEach(Runnable::run);
        }).timeout(settings.queueTimeout(), Mono.defer(() -> {
            synchronized (this) { queueExpired++; }
            return Mono.error(overloaded("Admission queue wait expired"));
        }))
                // Если timeout/cancel выиграл гонку с передачей уже созданного
                // Lease, Reactor отбросит значение. Отброшенный ресурс тоже закрываем.
                .doOnDiscard(Lease.class, Lease::close);
    }

    private void cancel(Waiter waiter) {
        Lease lease;
        List<Runnable> signals = new ArrayList<>();
        synchronized (this) {
            waiter.cancelled = true;
            // Счётчик включает отмену ожидания как клиентом, так и таймером.
            if (queue.remove(waiter)) queueCancelled++;
            lease = waiter.lease;
            drain(signals);
        }
        if (lease != null) lease.close();
        signals.forEach(Runnable::run);
    }

    private State select(Set<String> excluded) {
        State best = null;
        int bestIndex = -1;
        for (int offset = 0; offset < backends.size(); offset++) {
            int index = (cursor + offset) % backends.size();
            State candidate = backends.get(index);
            if (candidate.healthy && !excluded.contains(candidate.config.id())
                    && candidate.active < candidate.config.maxConcurrent()
                    && (best == null || candidate.active < best.active)) {
                best = candidate;
                bestIndex = index;
            }
        }
        // При равной загрузке вращаем приоритет, иначе одиночные запросы всегда
        // уходили бы в первый backend списка. Сравниваем active, не latency/токены.
        if (best != null) cursor = (bestIndex + 1) % backends.size();
        return best;
    }

    private void grant(Waiter waiter, State state, List<Runnable> signals) {
        // Выбор и active++ находятся под ОДНИМ lock: два параллельных запроса
        // не могут одновременно забрать последний свободный slot.
        state.active++;
        state.peak = Math.max(state.peak, state.active);
        state.attempts++;
        admitted++;
        waiter.lease = new Lease(state);
        signals.add(() -> waiter.sink.success(waiter.lease));
    }

    private void drain(List<Runnable> signals) {
        while (!queue.isEmpty()) {
            Waiter waiter = queue.peekFirst();
            // Таймер может ещё ждать CPU, а slot уже освободился. Проверяем
            // исходный deadline по монотонным часам ПЕРЕД резервированием.
            if (waiter.expired.getAsBoolean()) {
                queue.removeFirst();
                signals.add(() -> waiter.sink.error(new TimeoutException("Request deadline expired in queue")));
                continue;
            }
            if (!hasHealthy(waiter.excluded)) {
                queue.removeFirst();
                rejected++;
                signals.add(() -> waiter.sink.error(unavailable()));
                continue;
            }
            State state = select(waiter.excluded);
            // Строгая FIFO: новичок/retry не обгоняет ранее ожидающего. Возможен
            // head-of-line blocking из-за excluded backend; queue-timeout его ограничит.
            if (state == null) break;
            queue.removeFirst();
            grant(waiter, state, signals);
        }
    }

    private boolean hasHealthy(Set<String> excluded) {
        return backends.stream().anyMatch(b -> b.healthy && !excluded.contains(b.config.id()));
    }

    public synchronized boolean hasAlternative(Set<String> excluded) { return hasHealthy(excluded); }
    public synchronized void recordRetry() { retries++; }

    /** Версия не позволяет запоздавшей успешной probe затереть более свежую ошибку запроса. */
    public synchronized long healthVersion(String id) { return state(id).healthVersion; }

    public void probeResult(String id, long version, boolean healthy) {
        List<Runnable> signals = new ArrayList<>();
        synchronized (this) {
            State state = state(id);
            if (state.healthVersion != version) return;
            state.healthy = healthy;
            state.probed = true;
            drain(signals);
        }
        signals.forEach(Runnable::run);
    }

    public void markUnavailable(String id) {
        List<Runnable> signals = new ArrayList<>();
        synchronized (this) {
            State state = state(id);
            state.healthVersion++;
            state.healthy = false;
            drain(signals);
        }
        signals.forEach(Runnable::run);
    }

    private State state(String id) {
        return backends.stream().filter(b -> b.config.id().equals(id)).findFirst().orElseThrow();
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(queue.size(), settings.queueCapacity(), admitted, rejected,
                queueExpired, queueCancelled, retries, backends.stream().map(b ->
                new BackendSnapshot(b.config.id(), b.probed ? (b.healthy ? "UP" : "DOWN") : "UNKNOWN",
                        b.active, b.config.maxConcurrent(), b.peak, b.attempts)).toList());
    }

    public record Snapshot(int queued, int queueCapacity, long admittedAttempts, long rejected,
                           long queueExpired, long queueCancelled, long retries, List<BackendSnapshot> backends) {}
    public record BackendSnapshot(String id, String health, int active, int limit, int peak, long attempts) {}

    public final class Lease implements AutoCloseable {
        private final State state;
        private final AtomicBoolean closed = new AtomicBoolean();
        private Lease(State state) { this.state = state; }
        public LabProperties.Backend backend() { return state.config; }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) return;
            List<Runnable> signals = new ArrayList<>();
            synchronized (BackendPool.this) {
                state.active--;
                drain(signals);
            }
            signals.forEach(Runnable::run);
        }
    }

    private static final class State {
        final LabProperties.Backend config;
        boolean healthy, probed;
        int active, peak;
        long attempts, healthVersion;
        State(LabProperties.Backend config) { this.config = config; }
    }

    private static final class Waiter {
        MonoSink<Lease> sink;
        final Set<String> excluded;
        final BooleanSupplier expired;
        boolean cancelled;
        Lease lease;
        Waiter(Set<String> excluded, BooleanSupplier expired) { this.excluded = excluded; this.expired = expired; }
    }

    private static ResponseStatusException unavailable() {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "No healthy eligible backend");
    }

    private static ResponseStatusException overloaded(String message) {
        return new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, message);
    }
}
