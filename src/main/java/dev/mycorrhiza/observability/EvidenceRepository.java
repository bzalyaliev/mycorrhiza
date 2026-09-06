package dev.mycorrhiza.observability;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

/**
 * Read-only каталог локальных измерений. Это НЕ раздача произвольной папки через HTTP.
 * Разрешены только четыре имени артефактов внутри завершённого evidence pack.
 * Ни загрузки файлов, ни удаления, ни запуска экспериментов здесь нет.
 *
 * Важно для Reactor: java.nio.file всё ещё блокирует вызывающий поток.
 * Контроллер обязан вызывать этот класс на отдельном boundedElastic scheduler,
 * а не на Netty event-loop, который в это время обслуживает SSE.
 */
@Component
@Profile("proxy")
public class EvidenceRepository {
    private static final Set<String> ARTIFACTS = Set.of("summary.json", "manifest.json", "trace.json", "requests.jsonl");
    private static final int JSON_LIMIT = 2 * 1024 * 1024;
    private static final int DATA_LIMIT = 16 * 1024 * 1024;
    private static final int MAX_RUNS = 100;
    private static final int MAX_ENTRIES = 2000;
    private final Path root;
    private final ObjectMapper json;

    public EvidenceRepository(@Value("${lab.ui.results-directory:results}") String directory, ObjectMapper json) {
        this.root = Path.of(directory).toAbsolutePath().normalize();
        this.json = json;
    }

    public Catalog catalog() throws IOException {
        if (!Files.exists(root, LinkOption.NOFOLLOW_LINKS)) return new Catalog(List.of(), List.of(), 0);
        requireDirectory(root);
        List<Path> entries;
        try (var paths = Files.list(root)) {
            entries = paths.limit(MAX_ENTRIES + 1L).toList();
        }
        if (entries.size() > MAX_ENTRIES) throw unavailable("Слишком много файлов в results; используйте отдельный каталог");
        var warnings = new ArrayList<String>();
        var runs = new ArrayList<Run>();
        int incomplete = 0;
        var directories = entries.stream().filter(p -> Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS))
                .sorted(Comparator.comparing((Path p) -> p.getFileName().toString()).reversed()).toList();
        for (Path directory : directories) {
            String id = directory.getFileName().toString();
            if (!Files.isRegularFile(directory.resolve("COMPLETE"), LinkOption.NOFOLLOW_LINKS)) {
                incomplete++;
                continue;
            }
            if (runs.size() == MAX_RUNS) {
                warnings.add("Показаны только последние 100 доступных пакетов");
                break;
            }
            try {
                Verified pack = verify(id);
                // Возвращаем данные, а не HTML: в браузере они попадут в textContent.
                // Manifest содержит только уже записанные loadgen lab-метаданные.
                runs.add(new Run(id, pack.summary(), pack.manifest()));
            } catch (IOException | RuntimeException error) {
                // Один незавершённый/испорченный пакет не прячет остальные результаты.
                // Не отправляем текст IOException: он может содержать абсолютные пути.
                warnings.add(id + ": пакет недоступен или не прошёл проверку структуры/SHA-256");
            }
        }
        return new Catalog(List.copyOf(runs), List.copyOf(warnings), incomplete);
    }

    public byte[] artifact(String id, String filename) throws IOException {
        if (!ARTIFACTS.contains(filename)) throw notFound();
        Verified pack = verify(id);
        // Отдаём те же байты, которые проверили, а не перечитываем файл после проверки.
        return switch (filename) {
            case "summary.json" -> pack.summaryBytes();
            case "manifest.json" -> pack.manifestBytes();
            case "trace.json" -> pack.traceBytes();
            case "requests.jsonl" -> pack.requestBytes();
            default -> throw notFound();
        };
    }

    private Verified verify(String id) throws IOException {
        // Никаких '/', '..', percent escapes и абсолютных путей из URL.
        if (!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}") || id.contains("..")) throw notFound();
        requireDirectory(root);
        Path directory = root.resolve(id);
        requireDirectory(directory);
        readBounded(directory.resolve("COMPLETE"), 1024);
        byte[] manifestBytes = readBounded(directory.resolve("manifest.json"), JSON_LIMIT);
        byte[] summaryBytes = readBounded(directory.resolve("summary.json"), JSON_LIMIT);
        byte[] traceBytes = readBounded(directory.resolve("trace.json"), DATA_LIMIT);
        byte[] requestBytes = readBounded(directory.resolve("requests.jsonl"), DATA_LIMIT);
        JsonNode manifest = json.readTree(manifestBytes);
        JsonNode summary = json.readTree(summaryBytes);
        if (manifest == null || summary == null || manifest.path("schemaVersion").asInt() != 1
                || summary.path("schemaVersion").asInt() != 1 || !summary.path("overall").isObject()
                || !summary.path("byClass").isObject() || !summary.path("measurementValid").isBoolean()
                || !manifest.path("measurementValid").isBoolean()
                || manifest.path("measurementValid").asBoolean() != summary.path("measurementValid").asBoolean()) {
            throw unavailable("Неизвестный формат evidence pack");
        }
        requireHash(manifest, "summarySha256", summaryBytes);
        requireHash(manifest, "traceSha256", traceBytes);
        requireHash(manifest, "requestsSha256", requestBytes);
        // SHA подтверждает согласованность файлов с manifest, НЕ научную достоверность
        // и НЕ криптографическую аттестацию работающего сервера. UI явно пишет об этом.
        return new Verified(summary, manifest, summaryBytes, manifestBytes, traceBytes, requestBytes);
    }

    private static byte[] readBounded(Path path, int limit) throws IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > limit) throw notFound();
        // NOFOLLOW_LINKS запрещает подмену конечного файла symlink. Сам каталог тоже
        // проверен выше. Каталог results должен принадлежать доверенному локальному
        // пользователю: этот API не является sandbox против гонок записи на диске.
        try (var channel = Files.newByteChannel(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
             var input = Channels.newInputStream(channel)) {
            byte[] bytes = input.readNBytes(limit + 1);
            if (bytes.length > limit) throw notFound();
            return bytes;
        }
    }

    private static void requireDirectory(Path directory) {
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) throw notFound();
    }

    private static void requireHash(JsonNode manifest, String field, byte[] bytes) {
        try {
            String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
            if (!hash.equals(manifest.path(field).asText())) throw unavailable("SHA-256 не совпадает");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static ResponseStatusException notFound() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Evidence pack или артефакт недоступен");
    }

    private static ResponseStatusException unavailable(String message) {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, message);
    }

    public record Run(String id, JsonNode summary, JsonNode manifest) { }
    public record Catalog(List<Run> runs, List<String> warnings, int incomplete) { }
    private record Verified(JsonNode summary, JsonNode manifest, byte[] summaryBytes,
                            byte[] manifestBytes, byte[] traceBytes, byte[] requestBytes) { }
}
