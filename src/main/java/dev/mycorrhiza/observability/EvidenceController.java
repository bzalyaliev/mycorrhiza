package dev.mycorrhiza.observability;

import jakarta.annotation.PreDestroy;
import org.springframework.context.annotation.Profile;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/** API UI отделён от inference: только GET, нет побочных действий над экспериментом. */
@RestController
@Profile("proxy")
public class EvidenceController {
    private final EvidenceRepository repository;
    // Отдельная ограниченная очередь файлового I/O: UI не занимает event-loop SSE
    // и не создаёт неограниченное число потоков при повторных нажатиях «Обновить».
    private final Scheduler files = Schedulers.newBoundedElastic(2, 16, "evidence-files");

    public EvidenceController(EvidenceRepository repository) { this.repository = repository; }

    @GetMapping("/lab/runs")
    public Mono<ResponseEntity<EvidenceRepository.Catalog>> runs() {
        // fromCallable ленивый: чтение начинается только при подписке WebFlux.
        // subscribeOn переносит и сам вызов repository.catalog(), и чтение файлов.
        // Mono.just(repository.catalog()) было бы ошибкой: диск прочитался бы сразу,
        // ещё ДО переключения scheduler, прямо в потоке HTTP-обработчика.
        return Mono.fromCallable(repository::catalog).subscribeOn(files)
                .map(catalog -> ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(catalog));
    }

    @GetMapping("/lab/runs/{id}/{filename}")
    public Mono<ResponseEntity<byte[]>> artifact(@PathVariable String id, @PathVariable String filename) {
        return Mono.fromCallable(() -> repository.artifact(id, filename)).subscribeOn(files)
                .map(bytes -> ResponseEntity.ok().cacheControl(CacheControl.noStore())
                        .contentType(filename.endsWith("jsonl") ? MediaType.TEXT_PLAIN : MediaType.APPLICATION_JSON)
                        .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + filename + "\"")
                        .header("X-Content-Type-Options", "nosniff").body(bytes));
    }

    @PreDestroy
    void stop() { files.dispose(); }
}
