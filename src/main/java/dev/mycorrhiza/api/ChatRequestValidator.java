package dev.mycorrhiza.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/**
 * V0 поддерживает текстовые messages и stream=true, а не весь API провайдера.
 * ObjectNode нужен намеренно: после проверки передаём ИСХОДНЫЙ JSON целиком.
 * DTO только с model/messages/stream мог бы незаметно потерять temperature,
 * metadata и другие дополнительные поля при повторной сериализации.
 */
public final class ChatRequestValidator {
    private ChatRequestValidator() {}

    public static void validate(ObjectNode request) {
        require(request != null, "JSON object is required");
        require(request.path("stream").isBoolean() && request.path("stream").booleanValue(),
                "This slice supports stream=true only");
        require(text(request.path("model")), "model must be a non-empty string");
        JsonNode messages = request.path("messages");
        require(messages.isArray() && !messages.isEmpty(), "messages must be a non-empty array");
        for (JsonNode message : messages) {
            require(message.isObject() && text(message.path("role"))
                            && message.path("content").isTextual(),
                    "Each message must have a string role and text content");
        }
        if (request.has("max_tokens")) {
            JsonNode maxTokens = request.path("max_tokens");
            require(maxTokens.isIntegralNumber() && maxTokens.canConvertToInt()
                            && maxTokens.intValue() >= 1 && maxTokens.intValue() <= 1024,
                    "max_tokens must be an integer between 1 and 1024 in this slice");
        }
    }

    private static boolean text(JsonNode value) {
        return value.isTextual() && !value.textValue().isBlank();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
        }
    }
}
