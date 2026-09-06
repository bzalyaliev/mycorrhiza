package dev.mycorrhiza.proxy;

import dev.mycorrhiza.LabProperties;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Health проверяет готовность endpoint, а НЕ свободные stream slots или TTFT-SLO. */
@Component
@Profile("proxy")
public class BackendHealthMonitor {
    private final WebClient client;
    private final BackendPool pool;
    private final LabProperties.Proxy settings;
    private final AtomicBoolean started = new AtomicBoolean();
    private Disposable loop;

    public BackendHealthMonitor(WebClient upstreamClient, BackendPool pool, LabProperties properties) {
        client = upstreamClient;
        this.pool = pool;
        settings = properties.proxy();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!started.compareAndSet(false, true)) return;
        // Это единственный инфраструктурный subscribe, принадлежащий lifecycle
        // приложения. В обработчике HTTP subscribe запрещён: потеряем cancellation.
        // repeat + delay дают fixed delay без накопления тиков, если probe медленная.
        loop = Mono.defer(this::checkOnce)
                .then(Mono.delay(settings.healthInterval())).repeat().subscribe();
    }

    public Mono<Void> checkOnce() {
        return Flux.fromIterable(settings.backends()).flatMap(backend -> Mono.defer(() -> {
            long version = pool.healthVersion(backend.id());
            return client.get().uri(backend.endpoint(backend.healthPath()))
                    .exchangeToMono(response -> response.releaseBody()
                            .thenReturn(response.statusCode().is2xxSuccessful()))
                    .timeout(settings.healthTimeout())
                    .onErrorReturn(false)
                    .doOnNext(healthy -> pool.probeResult(backend.id(), version, healthy));
        }), settings.backends().size()).then();
    }

    @PreDestroy
    public void stop() { if (loop != null) loop.dispose(); }
}
