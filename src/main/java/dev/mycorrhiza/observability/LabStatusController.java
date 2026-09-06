package dev.mycorrhiza.observability;

import java.util.Map;
import dev.mycorrhiza.LabProperties;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Локальный учебный endpoint: после отмены здесь должны стать видны active=0/cancelled+1. */
@RestController
public class LabStatusController {
    private final StreamMetrics metrics;
    private final LabProperties properties;
    private final Environment environment;

    public LabStatusController(StreamMetrics metrics, LabProperties properties, Environment environment) {
        this.metrics = metrics;
        this.properties = properties;
        this.environment = environment;
    }

    @GetMapping("/lab/health")
    public Map<String, String> health() { return Map.of("status", "UP"); }

    @GetMapping("/lab/status")
    public StreamMetrics.Snapshot status() { return metrics.snapshot(); }

    @GetMapping("/lab/config")
    public Map<String, Object> config() {
        // Только allowlist наших несекретных lab-настроек, НЕ Environment целиком:
        // нельзя случайно опубликовать переменные окружения и будущие API keys.
        boolean fake = environment.acceptsProfiles(Profiles.of("fake"));
        return Map.of("mode", fake ? "fake" : "proxy", "policy", fake ? "fake" : "least-in-flight-v1",
                "processId", ProcessHandle.current().pid(), "streamLimit", properties.maxConcurrentStreams(),
                "settings", fake ? properties.fake() : properties.proxy());
    }
}
