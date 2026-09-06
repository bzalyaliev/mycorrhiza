package dev.mycorrhiza.proxy;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.mycorrhiza.api.ChatRequestValidator;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@Profile("proxy")
public class ProxyController {
    private final StreamingProxy proxy;

    public ProxyController(StreamingProxy proxy) { this.proxy = proxy; }

    @PostMapping(value = "/v1/chat/completions", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> chat(@RequestBody ObjectNode request, ServerHttpResponse response) {
        ChatRequestValidator.validate(request);
        response.getHeaders().setCacheControl("no-store");
        response.getHeaders().set("X-Accel-Buffering", "no");

        // Здесь принципиально НЕТ block(), collectList() и subscribe().
        // block() занял бы event-loop; collectList() дождался бы всего ответа;
        // ручной subscribe() оторвал бы upstream от lifecycle HTTP-клиента.
        // Spring сам подписывается, пишет/flush-ит SSE и отменяет подписку при disconnect.
        return proxy.forward(request);
    }
}
