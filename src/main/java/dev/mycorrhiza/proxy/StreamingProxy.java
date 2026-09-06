package dev.mycorrhiza.proxy;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.mycorrhiza.LabProperties;
import dev.mycorrhiza.observability.StreamMetrics;
import java.util.HashSet;
import java.util.Set;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.context.annotation.Profile;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Flux<T> — будущий поток 0..N элементов, Mono<T> — будущий результат 0..1.
 * Это НЕ коллекции и не запущенные задачи. WebFlux подписывается на наш Flux,
 * и лишь тогда начинается admission -> HTTP -> пересылка SSE.
 */
@Service
@Profile("proxy")
public class StreamingProxy {
    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE_TYPE =
            new ParameterizedTypeReference<>() {};
    private final WebClient upstream;
    private final LabProperties.Proxy settings;
    private final StreamMetrics metrics;
    private final BackendPool pool;

    public StreamingProxy(WebClient upstreamClient, LabProperties properties, StreamMetrics metrics, BackendPool pool) {
        upstream = upstreamClient;
        settings = properties.proxy();
        this.metrics = metrics;
        this.pool = pool;
    }

    public Flux<ServerSentEvent<String>> forward(ObjectNode request) {
        return Flux.defer(() -> {
            long startedAt = System.nanoTime();
            AtomicBoolean deadlineHit = new AtomicBoolean();
            // Одна session = один клиентский запрос, а не попытка. active включает
            // ожидание в очереди. Per-backend active отдельно ведёт BackendPool.
            StreamMetrics.Session session = metrics.start();
            return attempt(request, new HashSet<>(), startedAt)
                    // Один таймер вокруг ВСЕХ попыток, включая admission queue.
                    // Retry не получает новый total-timeout. Mono.delay использует
                    // относительное время, изменения системных часов ему не мешают.
                    // Companion выдаёт ОБЫЧНЫЙ сигнал: takeUntilOther сначала
                    // отменяет основную цепочку. Ошибку добавляем ПОСЛЕ cleanup.
                    // В Reactor 3.7.19 error от companion сам по себе не отменяет
                    // main; это оставляло queued request / HTTP stream в фоне.
                    .takeUntilOther(Mono.delay(Duration.ofNanos(Math.max(0,
                                    settings.totalTimeout().toNanos() - (System.nanoTime() - startedAt))))
                            .doOnNext(ignored -> deadlineHit.set(true)))
                    .concatWith(Flux.defer(() -> deadlineHit.get()
                            ? Flux.error(new TimeoutException("Total request deadline exceeded")) : Flux.empty()))
                    .doOnNext(event -> session.event())
                    // Реактивный finally: работает для complete, error И cancel.
                    // try/finally вокруг return освободил бы ресурс ещё ДО подписки.
                    .doFinally(session::finish);
        });
    }

    private Flux<ServerSentEvent<String>> attempt(ObjectNode request, Set<String> visited, long startedAt) {
        return Flux.defer(() -> {
            AtomicBoolean emitted = new AtomicBoolean();
            AtomicReference<String> selected = new AtomicReference<>();
            // use — аналог try-with-resources: BackendPool владеет записью
            // запроса ещё до очереди и закрывает её при complete/error/cancel.
            // Cleanup eager: сначала release, затем возможный retry ниже.
            return pool.<ServerSentEvent<String>>use(visited, () -> expired(startedAt), lease -> {
                        String id = lease.backend().id();
                        selected.set(id);
                        visited.add(id);
                        return exchange(request, lease.backend())
                                // Transport silence guard, не TTFT-SLO: role и
                                // heartbeat тоже сбрасывают этот таймер.
                                .timeout(settings.eventTimeout())
                                .doOnNext(event -> emitted.set(true))
                                .doOnError(error -> {
                                    // 429 означает overload, не «сервер умер».
                                    if (retryable(error) && !(error instanceof WebClientResponseException response
                                            && response.getStatusCode().value() == 429)) {
                                        pool.markUnavailable(id);
                                    }
                                });
                    })
                    .onErrorResume(error -> {
                        // Намеренно СТРОЖЕ «до первого текста»: после любого SSE,
                        // включая role/unknown/tool call, retry запрещён. Иначе
                        // можно смешать id/metadata/контент двух генераций.
                        // Для text-generation возможна лишняя работа backend до
                        // отмены; это не exactly-once выполнение и не tool executor.
                        if (selected.get() != null && !emitted.get() && retryable(error) && !expired(startedAt)
                                && visited.size() < settings.maxAttempts() && pool.hasAlternative(visited)) {
                            pool.recordRetry();
                            // На ДРУГОЙ backend, через ту же FIFO, с исходным JSON.
                            // Не обходим Retry-After повтором на том же origin.
                            return attempt(request, visited, startedAt);
                        }
                        return Flux.error(error);
                    });
        });
    }

    private boolean expired(long startedAt) {
        return System.nanoTime() - startedAt >= settings.totalTimeout().toNanos();
    }

    private Flux<ServerSentEvent<String>> exchange(ObjectNode request, LabProperties.Backend backend) {
        return upstream.post().uri(backend.endpoint("/v1/chat/completions"))
                .contentType(MediaType.APPLICATION_JSON).accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(request)
                // Не subscribe: HTTP остаётся в общей цепочке, поэтому закрытие
                // клиентского соединения отменит upstream и освободит Lease.
                .exchangeToFlux(response -> {
                    if (!response.statusCode().is2xxSuccessful()) {
                        return response.createException().flatMapMany(Flux::error);
                    }
                    MediaType type = response.headers().contentType().orElse(null);
                    if (type == null || !MediaType.TEXT_EVENT_STREAM.isCompatibleWith(type)) {
                        return response.releaseBody().thenMany(Flux.error(new ResponseStatusException(
                                HttpStatus.BAD_GATEWAY, "Upstream did not return text/event-stream")));
                    }
                    AtomicBoolean done = new AtomicBoolean();
                    // data остаётся строкой, неизвестные JSON-поля не теряются.
                    // SSE framing нормализуется, весь ответ в память не собираем.
                    return response.bodyToFlux(SSE_TYPE)
                            .doOnNext(event -> { if ("[DONE]".equals(event.data())) done.set(true); })
                            .takeUntil(event -> done.get())
                            // Нормальный TCP EOF без [DONE] — не успешный ответ.
                            // После начала SSE handler уже не может заменить 200;
                            // он оборвёт stream, а клиент увидит incomplete response.
                            .concatWith(Flux.defer(() -> done.get() ? Flux.empty()
                                    : Flux.error(new ResponseStatusException(HttpStatus.BAD_GATEWAY,
                                            "Upstream stream ended without [DONE]"))));
                });
    }

    private static boolean retryable(Throwable error) {
        if (error instanceof WebClientRequestException || error instanceof TimeoutException) return true;
        if (error instanceof WebClientResponseException response) {
            int status = response.getStatusCode().value();
            return status == 429 || status == 502 || status == 503 || status == 504;
        }
        // Validation/4xx, oversized SSE, malformed protocol и ошибки admission
        // не превращаем в retry storm. Список ошибок намеренно явный и короткий.
        return false;
    }
}
