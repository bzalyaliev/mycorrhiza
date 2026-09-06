package dev.mycorrhiza.fake;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.mycorrhiza.LabProperties;
import dev.mycorrhiza.api.ChatRequestValidator;
import dev.mycorrhiza.observability.StreamMetrics;
import java.time.Instant;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Управляемый источник SSE. Он занимает slot на весь stream и освобождает его
 * при completion/error/cancel. Это проверка транспорта, ещё не модель GPU serving.
 */
@RestController
@Profile("fake")
public class FakeLlmController {
    private final LabProperties.Fake settings;
    private final StreamMetrics metrics;

    public FakeLlmController(LabProperties properties, StreamMetrics metrics) {
        settings = properties.fake();
        this.metrics = metrics;
    }

    @PostMapping(value = "/v1/chat/completions", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> chat(@RequestBody ObjectNode request) {
        ChatRequestValidator.validate(request);

        // Возвращаем рецепт будущего потока, а не готовый List токенов.
        // Пока Spring не подпишется на Flux, здесь не займётся ни один slot.
        return Flux.defer(() -> {
            StreamMetrics.Session session = metrics.start();
            // Внутренний defer превращает даже ошибку создания потока в onError,
            // чтобы уже занятый slot обязательно дошёл до doFinally.
            return Flux.defer(() -> generate(request))
                    .doOnNext(event -> session.event())
                    .doFinally(session::finish);
        });
    }

    private Flux<ServerSentEvent<String>> generate(ObjectNode request) {
        String id = "chatcmpl-fake-" + UUID.randomUUID();
        long created = Instant.now().getEpochSecond();
        String model = request.path("model").asText();
        // У fake max_tokens означает ЧИСЛО ФРАГМЕНТОВ, а не настоящий tokenizer.
        int chunks = request.path("max_tokens").asInt(16);

        // Role-only event специально отделён: первый SSE ещё не означает TTFT!
        ObjectNode role = request.objectNode().put("role", "assistant");
        Mono<ServerSentEvent<String>> opening = Mono.just(event(request, id, created, model, role, null))
                .delayElement(settings.prefillDelay());

        String[] words = {"Это ", "учебный ", "поток ", "от ", "fake ", "LLM. "};
        Flux<ServerSentEvent<String>> content = Flux.range(0, chunks)
                // concatMap сохраняет порядок: следующий внутренний Mono начинается
                // после предыдущего. Prefetch=1 ограничивает запас подготовленной работы.
                // flatMap с concurrency > 1 мог бы поменять порядок фрагментов.
                .concatMap(index -> Mono.delay(settings.chunkDelay())
                        // Mono.delay планирует сигнал таймером и возвращает поток CPU.
                        // Thread.sleep здесь заблокировал бы event-loop/worker.
                        .map(ignored -> event(request, id, created, model,
                                request.objectNode().put("content", words[index % words.length]), null)), 1);

        ServerSentEvent<String> finish = event(request, id, created, model, request.objectNode(), "length");
        // concat не собирает весь ответ: подписывается на части последовательно.
        // При cancel отменяется текущий Mono.delay; следующие кусочки не генерируются.
        return Flux.concat(opening, content, Mono.just(finish), Mono.just(ServerSentEvent.builder("[DONE]").build()));
    }

    private ServerSentEvent<String> event(ObjectNode factory, String id, long created,
                                          String model, ObjectNode delta, String finishReason) {
        ObjectNode payload = factory.objectNode()
                .put("id", id).put("object", "chat.completion.chunk")
                .put("created", created).put("model", model);
        ObjectNode choice = payload.putArray("choices").addObject().put("index", 0);
        choice.set("delta", delta);
        if (finishReason == null) choice.putNull("finish_reason");
        else choice.put("finish_reason", finishReason);
        return ServerSentEvent.builder(payload.toString()).build();
    }
}
