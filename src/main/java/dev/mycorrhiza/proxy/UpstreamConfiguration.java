package dev.mycorrhiza.proxy;

import dev.mycorrhiza.LabProperties;
import io.netty.channel.ChannelOption;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

@Configuration
@Profile("proxy")
public class UpstreamConfiguration {
    @Bean(destroyMethod = "dispose")
    ConnectionProvider upstreamConnections(LabProperties properties) {
        return ConnectionProvider.builder("llm-upstream")
                // Пул Netty лимитирует соединения к каждому origin. Оставляем
                // отдельное место health probe даже при заполненных stream slots.
                .maxConnections(properties.proxy().backends().stream()
                        .mapToInt(backend -> backend.maxConcurrent() + 1).max().orElseThrow())
                .pendingAcquireMaxCount(properties.maxConcurrentStreams())
                .pendingAcquireTimeout(properties.proxy().connectTimeout())
                .build();
    }

    @Bean
    WebClient upstreamClient(LabProperties properties, ConnectionProvider upstreamConnections) {
        HttpClient http = HttpClient.create(upstreamConnections)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS,
                        Math.toIntExact(properties.proxy().connectTimeout().toMillis()))
                // Netty умеет автоматически повторить некоторые оборванные соединения.
                // Retry принадлежит StreamingProxy: только явная вторая попытка
                // на другом backend и только пока не передано ни одного SSE event.
                .disableRetry(true);

        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(http))
                // SSE-декодер собирает ОДНО событие до пустой строки. Ограничиваем
                // размер этого события, чтобы backend не заставил копить бесконечный JSON.
                .codecs(config -> config.defaultCodecs()
                        .maxInMemorySize(properties.proxy().maxEventBytes()))
                .build();
    }
}
