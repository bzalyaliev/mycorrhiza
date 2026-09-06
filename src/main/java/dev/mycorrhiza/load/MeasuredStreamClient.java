package dev.mycorrhiza.load;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.time.Duration;
import java.util.Set;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

/** Клиент измерений: никаких повторов, накопления всего ответа и подмены TTFT первым SSE. */
public final class MeasuredStreamClient implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE = new ParameterizedTypeReference<>() {};
    private final ConnectionProvider connections;
    private final WebClient client;

    public MeasuredStreamClient(URI origin, int maxInFlight) {
        // Этот loadgen предназначен только для локального fake lab. Не допускаем
        // случайного платного/чужого endpoint в нагрузочный эксперимент.
        if (!"http".equals(origin.getScheme()) || !Set.of("127.0.0.1", "localhost", "[::1]").contains(origin.getHost())
                || origin.getRawUserInfo() != null || origin.getRawQuery() != null || origin.getRawFragment() != null
                || !(origin.getPath().isEmpty() || origin.getPath().equals("/")) || maxInFlight < 1 || maxInFlight > 1024) {
            throw new IllegalArgumentException("Loadgen requires a loopback HTTP origin and maxInFlight 1..1024");
        }
        connections = ConnectionProvider.builder("loadgen")
                .maxConnections(maxInFlight + 1).pendingAcquireMaxCount(1)
                .pendingAcquireTimeout(Duration.ofMillis(100)).build();
        client = WebClient.builder().baseUrl(origin.toString())
                .clientConnector(new ReactorClientHttpConnector(HttpClient.create(connections).disableRetry(true)
                        .option(io.netty.channel.ChannelOption.CONNECT_TIMEOUT_MILLIS, 1000)))
                .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(65536)).build();
    }

    public Mono<JsonNode> status(String path) {
        return client.get().uri(path).retrieve().bodyToMono(JsonNode.class).timeout(Duration.ofSeconds(2));
    }

    public Mono<RequestResult> measure(LoadTrace.Request request, long originNs) {
        return Mono.defer(() -> {
            Observation observation = new Observation(request, originNs);
            var body = JSON.createObjectNode().put("model", "fake-llm").put("stream", true).put("max_tokens", request.maxTokens());
            body.putArray("messages").addObject().put("role", "user")
                    .put("content", "Синтетический запрос " + request.id() + ". Сохрани факт: код 7319.");
            Flux<ServerSentEvent<String>> events = client.post().uri("/v1/chat/completions")
                    .contentType(MediaType.APPLICATION_JSON).accept(MediaType.TEXT_EVENT_STREAM)
                    .bodyValue(body).exchangeToFlux(response -> {
                        observation.status = response.statusCode().value();
                        if (observation.status != 200) {
                            observation.outcome = "http_error";
                            return response.releaseBody().thenMany(Flux.empty());
                        }
                        if (!MediaType.TEXT_EVENT_STREAM.isCompatibleWith(response.headers().contentType()
                                .orElse(MediaType.APPLICATION_OCTET_STREAM))) {
                            observation.outcome = "protocol_error";
                            return response.releaseBody().thenMany(Flux.empty());
                        }
                        return response.bodyToFlux(SSE).doOnNext(observation::event).takeUntil(event -> observation.done);
                    });

            // Как в proxy: таймер сначала отменяет HTTP обычным сигналом.
            // Нельзя ограничиться HttpRequest/header timeout: тело может зависнуть.
            return events.takeUntilOther(Mono.delay(Duration.ofMillis(request.e2eTimeoutMs()))
                            .doOnNext(ignored -> observation.outcome = "e2e_timeout"))
                    .then(Mono.fromSupplier(observation::result))
                    .onErrorResume(error -> {
                        observation.outcome = error instanceof IllegalArgumentException || error instanceof DataBufferLimitException
                                ? "protocol_error" : "transport_error";
                        return Mono.just(observation.result());
                    });
        });
    }

    /** Состояние принадлежит одной subscription; content не сохраняется в raw results. */
    private static final class Observation {
        final LoadTrace.Request request;
        final long origin, sent;
        volatile String outcome;
        int status, contentEvents, events;
        Long firstContent;
        long lastContent, maxGap;
        boolean done, finish;
        String streamId;

        Observation(LoadTrace.Request request, long origin) {
            this.request = request;
            this.origin = origin;
            sent = System.nanoTime() - origin;
        }

        void event(ServerSentEvent<String> event) {
            // Ограничены и размер одного события (codec), и число событий.
            // max_tokens fake — chunk count; неизвестный endpoint не должен
            // бесконечно слать мелкие heartbeat и занимать ресурсы клиента.
            if (++events > 4096) throw new IllegalArgumentException("Too many SSE events");
            if (event.data() == null || event.data().isBlank()) return;
            if (event.data().equals("[DONE]")) { done = true; return; }
            try {
                JsonNode payload = JSON.readTree(event.data());
                if (payload == null || !payload.isObject() || payload.has("error")) throw new IllegalArgumentException("Invalid chunk");
                String id = payload.path("id").asText("");
                if (!id.isEmpty()) {
                    if (streamId != null && !streamId.equals(id)) throw new IllegalArgumentException("Mixed stream IDs");
                    streamId = id;
                }
                JsonNode choice = payload.path("choices").path(0);
                String reason = choice.path("finish_reason").asText("");
                if (!reason.isEmpty()) {
                    if (!Set.of("stop", "length").contains(reason)) throw new IllegalArgumentException("Unsupported finish reason");
                    finish = true;
                }
                JsonNode contentNode = choice.path("delta").path("content");
                if (!contentNode.isMissingNode() && !contentNode.isNull() && !contentNode.isTextual()) {
                    throw new IllegalArgumentException("Non-text delta.content");
                }
                String content = contentNode.asText("");
                // Role/heartbeat/metadata не содержат content: они не заканчивают TTFT.
                if (!content.isEmpty()) {
                    long now = System.nanoTime() - origin;
                    if (firstContent == null) firstContent = now;
                    else maxGap = Math.max(maxGap, now - lastContent);
                    lastContent = now;
                    contentEvents++;
                }
            } catch (java.io.IOException error) {
                throw new IllegalArgumentException("Malformed SSE JSON", error);
            }
        }

        RequestResult result() {
            long ended = System.nanoTime() - origin;
            if (outcome == null) outcome = done && finish && contentEvents > 0 ? "completed" : "incomplete";
            return new RequestResult(request.id(), request.requestClass(), request.scheduledNs(), sent, ended,
                    outcome, status, firstContent, maxGap, contentEvents, done, finish,
                    request.ttftSloMs(), request.e2eTimeoutMs(), request.maxContentGapMs());
        }
    }

    @Override
    public void close() { connections.disposeLater().block(Duration.ofSeconds(3)); }
}
