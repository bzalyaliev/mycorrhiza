package dev.mycorrhiza;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Типизированное представление lab.* из YAML. Настройки проверяем при старте. */
@ConfigurationProperties("lab")
public record LabProperties(int maxConcurrentStreams, Proxy proxy, Fake fake) {
    public LabProperties {
        if (maxConcurrentStreams < 1) {
            throw new IllegalArgumentException("lab.max-concurrent-streams must be positive");
        }
    }

    public record Proxy(List<Backend> backends, Duration connectTimeout, Duration eventTimeout,
                        Duration totalTimeout, int maxEventBytes, int queueCapacity,
                        Duration queueTimeout, int maxAttempts, Duration healthInterval,
                        Duration healthTimeout) {
        public Proxy {
            backends = List.copyOf(backends);
            positive(connectTimeout, "connect-timeout");
            positive(eventTimeout, "event-timeout");
            positive(totalTimeout, "total-timeout");
            positive(queueTimeout, "queue-timeout");
            positive(healthInterval, "health-interval");
            positive(healthTimeout, "health-timeout");
            if (maxEventBytes < 1 || queueCapacity < 0 || maxAttempts < 1 || maxAttempts > 2
                    || backends.isEmpty()
                    || backends.stream().map(Backend::id).distinct().count() != backends.size()
                    || backends.stream().map(Backend::baseUrl).distinct().count() != backends.size()) {
                throw new IllegalArgumentException("Invalid proxy limits or duplicate/empty backends");
            }
        }
    }

    public record Backend(String id, URI baseUrl, int maxConcurrent, String healthPath) {
        public Backend {
            if (id == null || !id.matches("[a-zA-Z0-9_-]+") || maxConcurrent < 1
                    || baseUrl == null || baseUrl.getHost() == null
                    || !java.util.Set.of("http", "https").contains(baseUrl.getScheme())
                    || baseUrl.getRawUserInfo() != null || baseUrl.getRawQuery() != null
                    || baseUrl.getRawFragment() != null
                    || !(baseUrl.getPath().isEmpty() || baseUrl.getPath().equals("/"))
                    || healthPath == null || !healthPath.startsWith("/") || healthPath.startsWith("//")) {
                throw new IllegalArgumentException("Invalid backend: use an origin URL, positive capacity and health path");
            }
        }

        public URI endpoint(String path) { return baseUrl.resolve(path); }
    }

    public record Fake(Duration prefillDelay, Duration chunkDelay) {
        public Fake {
            positive(prefillDelay, "prefill-delay");
            positive(chunkDelay, "chunk-delay");
        }
    }

    private static void positive(Duration value, String name) {
        if (value == null || value.isNegative() || value.isZero()) {
            throw new IllegalArgumentException(name + " must be a positive duration");
        }
    }
}
