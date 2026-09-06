package dev.mycorrhiza.api;

import java.util.Map;
import java.util.concurrent.TimeoutException;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

@RestControllerAdvice
public class ApiExceptionHandler {
    @ExceptionHandler(Exception.class)
    public Mono<ResponseEntity<Map<String, Object>>> handle(Exception error, ServerHttpResponse response) {
        // После первого записанного event headers уже ушли. Нельзя заменить 200
        // на 504 или дописать JSON посередине SSE как будто это успешный ответ.
        // Даём серверу оборвать stream. Клиент обязан проверить наличие [DONE].
        // Позже появится отдельно согласованный протокол terminal SSE errors.
        if (response.isCommitted()) return Mono.error(error);

        HttpStatusCode status = HttpStatus.INTERNAL_SERVER_ERROR;
        String message = "Internal server error";
        String retryAfter = null;
        if (error instanceof WebClientResponseException upstream) {
            status = upstream.getStatusCode();
            message = "Upstream returned HTTP " + status.value();
            retryAfter = upstream.getHeaders().getFirst(HttpHeaders.RETRY_AFTER);
        } else if (error instanceof ResponseStatusException rejected) {
            status = rejected.getStatusCode();
            message = rejected.getReason() == null ? "Request rejected" : rejected.getReason();
        } else if (error instanceof TimeoutException) {
            status = HttpStatus.GATEWAY_TIMEOUT;
            message = "Upstream stream timed out";
        } else if (error instanceof WebClientRequestException) {
            status = HttpStatus.BAD_GATEWAY;
            message = "Cannot connect to upstream";
        } else if (error instanceof DataBufferLimitException) {
            status = HttpStatus.BAD_GATEWAY;
            message = "Upstream SSE event exceeds the configured limit";
        }
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON);
        if (status.value() == 429) builder.header(HttpHeaders.RETRY_AFTER, retryAfter == null ? "1" : retryAfter);
        return Mono.just(builder.body(Map.of("error", Map.of("message", message, "status", status.value()))));
    }
}
