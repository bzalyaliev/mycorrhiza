package dev.mycorrhiza.observability;

import dev.mycorrhiza.LabProperties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.SignalType;

/**
 * Маленький наблюдаемый lifecycle вместо большого metrics-стека на первом шаге.
 * active — локальный аварийный потолок logical requests (в proxy включая очередь).
 * Per-backend reservations считает отдельно BackendPool. Нельзя сделать
 * `if (active < limit) active++`: два event-loop потока могут увидеть один slot.
 * CAS (compareAndSet) резервирует его атомарно. Здесь никто не ждёт lock/semaphore.
 */
@Component
public class StreamMetrics {
    private static final Logger log = LoggerFactory.getLogger(StreamMetrics.class);
    private final int limit;
    private final AtomicInteger active = new AtomicInteger();
    private final AtomicInteger peak = new AtomicInteger();
    private final AtomicLong started = new AtomicLong();
    private final AtomicLong completed = new AtomicLong();
    private final AtomicLong cancelled = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong emittedEvents = new AtomicLong();

    public StreamMetrics(LabProperties properties) {
        limit = properties.maxConcurrentStreams();
    }

    public Session start() {
        while (true) {
            int current = active.get();
            if (current >= limit) {
                rejected.incrementAndGet();
                throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS,
                        "Local stream capacity exhausted");
            }
            if (active.compareAndSet(current, current + 1)) {
                peak.accumulateAndGet(current + 1, Math::max);
                long id = started.incrementAndGet();
                log.debug("stream={} started active={}", id, current + 1);
                return new Session(id);
            }
        }
    }

    public Snapshot snapshot() {
        // Это мониторинговый снимок нескольких атомарных счётчиков, не транзакция.
        // Во время работы поля могут относиться к соседним моментам. После drain
        // проверяем точный баланс: started == completed + cancelled + failed.
        return new Snapshot(active.get(), peak.get(), started.get(), completed.get(),
                cancelled.get(), failed.get(), rejected.get(), emittedEvents.get(), limit);
    }

    public record Snapshot(int active, int peak, long started, long completed, long cancelled,
                           long failed, long rejected, long emittedEvents, int limit) {}

    public final class Session {
        private final long id;
        private final AtomicBoolean released = new AtomicBoolean();

        private Session(long id) { this.id = id; }

        public void event() { emittedEvents.incrementAndGet(); }

        public void finish(SignalType signal) {
            // doFinally вызывается один раз для subscription. Дополнительный guard
            // защищает сам ресурс от двойного освобождения при будущем рефакторинге.
            if (!released.compareAndSet(false, true)) return;
            switch (signal) {
                case ON_COMPLETE -> completed.incrementAndGet();
                case CANCEL -> cancelled.incrementAndGet();
                default -> failed.incrementAndGet();
            }
            int remaining = active.decrementAndGet();
            // Не пишем prompts, ответы или credentials в log.
            log.debug("stream={} finished signal={} active={}", id, signal, remaining);
        }
    }
}
