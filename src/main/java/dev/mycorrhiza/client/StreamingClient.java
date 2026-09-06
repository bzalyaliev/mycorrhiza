package dev.mycorrhiza.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Учебный терминальный клиент. Он специально обычный, блокирующий: здесь один
 * main-поток и один пользователь, а не серверный event-loop с сотнями соединений.
 * Клиент НЕ является open-loop load generator и не измеряет преимущество policy.
 */
public final class StreamingClient {
    private StreamingClient() {}

    public static void main(String[] args) throws Exception {
        String baseUrl = args.length > 0 ? args[0] : "http://127.0.0.1:18080";
        int maxTokens = args.length > 1 ? Integer.parseInt(args[1]) : 16;
        int cancelAfter = args.length > 2 ? Integer.parseInt(args[2]) : 0;
        if (maxTokens < 1 || maxTokens > 1024 || cancelAfter < 0) {
            throw new IllegalArgumentException("maxTokens: 1..1024; cancelAfter: >= 0");
        }
        ObjectMapper mapper = new ObjectMapper();
        var body = mapper.createObjectNode().put("model", "fake-llm").put("stream", true)
                .put("max_tokens", maxTokens);
        body.putArray("messages").addObject().put("role", "user").put("content", "Покажи потоковый ответ.");
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/v1/chat/completions"))
                .timeout(Duration.ofSeconds(40))
                .header("Content-Type", "application/json").header("Accept", "text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString())).build();

        long start = System.nanoTime();
        // ofInputStream возвращает управление после headers, не после всего тела.
        // try-with-resources закрывает тело даже при раннем return: это наш disconnect.
        try (HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()) {
            HttpResponse<java.io.InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            try (var reader = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                if (response.statusCode() != 200) {
                    throw new IllegalStateException("HTTP " + response.statusCode() + ": " + reader.readLine());
                }
                StringBuilder data = new StringBuilder();
                int contentEvents = 0;
                boolean done = false;
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.startsWith("data:")) {
                        if (!data.isEmpty()) data.append('\n');
                        String value = line.substring(5);
                        data.append(value.startsWith(" ") ? value.substring(1) : value);
                    } else if (line.isEmpty() && !data.isEmpty()) {
                        String event = data.toString();
                        data.setLength(0);
                        if (event.equals("[DONE]")) {
                            done = true;
                            System.out.printf("%n[DONE] E2E: %.0f ms%n", millisSince(start));
                            break;
                        }
                        var payload = mapper.readTree(event);
                        String content = payload.path("choices").path(0).path("delta").path("content").asText("");
                        if (!content.isEmpty()) {
                            if (++contentEvents == 1) System.out.printf("TTFT: %.0f ms%n", millisSince(start));
                            System.out.print(content);
                            System.out.flush();
                            if (cancelAfter > 0 && contentEvents >= cancelAfter) {
                                System.out.printf("%nDisconnect after %d content fragments (intentional cancellation).%n", contentEvents);
                                return;
                            }
                        }
                    }
                }
                // HTTP 200 и несколько токенов недостаточны: проверяем завершение.
                if (!done) throw new IllegalStateException("Incomplete stream: no [DONE]");
            }
        }
    }

    private static double millisSince(long start) { return (System.nanoTime() - start) / 1_000_000.0; }
}
