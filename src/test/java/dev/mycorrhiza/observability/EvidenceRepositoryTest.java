package dev.mycorrhiza.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

/** Проверяем границы read-only UI, не отправляя ни одного inference-запроса. */
class EvidenceRepositoryTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    @TempDir Path temp;

    @Test
    void absentResultsDirectoryIsAnEmptyCatalog() throws Exception {
        var catalog = repository(temp.resolve("absent")).catalog();
        assertThat(catalog.runs()).isEmpty();
        assertThat(catalog.warnings()).isEmpty();
    }

    @Test
    void completePackHasVerifiedMetadataAndExactDownloadBytes() throws Exception {
        Path pack = pack("run-1", true);
        var repository = repository(temp);
        var catalog = repository.catalog();
        assertThat(catalog.runs()).hasSize(1);
        assertThat(catalog.runs().getFirst().id()).isEqualTo("run-1");
        assertThat(catalog.runs().getFirst().summary().path("measurementValid").asBoolean()).isTrue();
        for (String file : new String[]{"summary.json", "manifest.json", "trace.json", "requests.jsonl"}) {
            assertThat(repository.artifact("run-1", file)).isEqualTo(Files.readAllBytes(pack.resolve(file)));
        }
    }

    @Test
    void unfinishedPackIsSkippedAndCannotBeDownloaded() throws Exception {
        Files.createDirectory(temp.resolve("in-progress"));
        var repository = repository(temp);
        assertThat(repository.catalog().incomplete()).isEqualTo(1);
        assertThat(repository.catalog().runs()).isEmpty();
        assertThatThrownBy(() -> repository.artifact("in-progress", "summary.json")).isInstanceOf(ResponseStatusException.class);
    }

    @Test
    void oneCorruptedPackDoesNotHideOtherRuns() throws Exception {
        Path bad = pack("bad", true);
        pack("good", true);
        Files.writeString(bad.resolve("requests.jsonl"), "modified after COMPLETE");
        var repository = repository(temp);
        var catalog = repository.catalog();
        assertThat(catalog.runs()).extracting(EvidenceRepository.Run::id).containsExactly("good");
        assertThat(catalog.warnings()).hasSize(1);
        assertThatThrownBy(() -> repository.artifact("bad", "summary.json")).isInstanceOf(ResponseStatusException.class);
    }

    @Test
    void invalidMeasurementIsNotSilentlyPromotedToValid() throws Exception {
        pack("invalid-measurement", false);
        var catalog = repository(temp).catalog();
        assertThat(catalog.runs()).hasSize(1);
        assertThat(catalog.runs().getFirst().summary().path("measurementValid").asBoolean()).isFalse();
    }

    @Test
    void traversalAndNonAllowlistedFilesAreRejected() throws Exception {
        pack("safe", true);
        var repository = repository(temp);
        for (String id : new String[]{"../safe", "/safe", "safe/../safe", "%2e%2e", "safe.."}) {
            assertThatThrownBy(() -> repository.artifact(id, "summary.json")).isInstanceOf(ResponseStatusException.class);
        }
        for (String file : new String[]{"COMPLETE", ".env", "../manifest.json", "any.html"}) {
            assertThatThrownBy(() -> repository.artifact("safe", file)).isInstanceOf(ResponseStatusException.class);
        }
    }

    @Test
    void symlinkedDirectoriesAndArtifactsAreNotServed() throws Exception {
        Path original = pack("original", true);
        Files.createSymbolicLink(temp.resolve("alias"), original);
        var repository = repository(temp);
        assertThatThrownBy(() -> repository.artifact("alias", "summary.json")).isInstanceOf(ResponseStatusException.class);
        Path moved = Files.move(original.resolve("trace.json"), temp.resolve("outside-trace.json"));
        Files.createSymbolicLink(original.resolve("trace.json"), moved);
        assertThatThrownBy(() -> repository.artifact("original", "trace.json")).isInstanceOf(ResponseStatusException.class);
        assertThat(repository.catalog().runs()).isEmpty();
    }

    @Test
    void oversizedMetadataIsRejectedBeforeParsing() throws Exception {
        Path pack = pack("large", true);
        try (var file = Files.newByteChannel(pack.resolve("manifest.json"), StandardOpenOption.WRITE)) {
            file.position(2 * 1024 * 1024); file.write(ByteBuffer.wrap(new byte[]{0}));
        }
        assertThat(repository(temp).catalog().runs()).isEmpty();
    }

    @Test
    void blockingReadIsLazyAndRunsOutsideSubscriberEventLoop() {
        var thread = new AtomicReference<String>();
        var repository = new EvidenceRepository(temp.toString(), JSON) {
            @Override public Catalog catalog() {
                thread.set(Thread.currentThread().getName());
                return new Catalog(java.util.List.of(), java.util.List.of(), 0);
            }
        };
        var controller = new EvidenceController(repository);
        var eventLoop = Schedulers.newSingle("test-http-event-loop");
        try {
            var response = controller.runs();
            assertThat(thread.get()).isNull(); // fromCallable ещё не подписан.
            StepVerifier.create(response.subscribeOn(eventLoop)).expectNextCount(1).verifyComplete();
            assertThat(thread.get()).startsWith("evidence-files-").doesNotContain("test-http-event-loop");
        } finally {
            eventLoop.dispose(); controller.stop();
        }
    }

    @Test
    void httpContractIsReadOnlyNoStoreAndDownloadsAreAttachments() throws Exception {
        pack("http-test", true);
        var controller = new EvidenceController(repository(temp));
        try {
            var client = WebTestClient.bindToController(controller).build();
            client.get().uri("/lab/runs").exchange().expectStatus().isOk()
                    .expectHeader().valueEquals("Cache-Control", "no-store")
                    .expectBody().jsonPath("$.runs[0].id").isEqualTo("http-test");
            client.get().uri("/lab/runs/http-test/requests.jsonl").exchange().expectStatus().isOk()
                    .expectHeader().valueEquals("X-Content-Type-Options", "nosniff")
                    .expectHeader().valueEquals("Content-Disposition", "attachment; filename=\"requests.jsonl\"");
            client.get().uri("/lab/runs/http-test/.env").exchange().expectStatus().isNotFound();
            client.post().uri("/lab/runs").exchange().expectStatus().isEqualTo(405);
        } finally { controller.stop(); }
    }

    private EvidenceRepository repository(Path directory) { return new EvidenceRepository(directory.toString(), JSON); }

    private Path pack(String id, boolean valid) throws Exception {
        Path directory = Files.createDirectory(temp.resolve(id));
        byte[] summary = JSON.writeValueAsBytes(Map.of("schemaVersion", 1, "measurementValid", valid,
                "overall", Map.of("offered", 1), "byClass", Map.of()));
        byte[] trace = "{\"schemaVersion\":1}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] raw = "{\"id\":0}\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var manifest = new LinkedHashMap<String, Object>();
        manifest.put("schemaVersion", 1); manifest.put("measurementValid", valid);
        manifest.put("summarySha256", hash(summary)); manifest.put("traceSha256", hash(trace));
        manifest.put("requestsSha256", hash(raw));
        Files.write(directory.resolve("summary.json"), summary);
        Files.write(directory.resolve("trace.json"), trace);
        Files.write(directory.resolve("requests.jsonl"), raw);
        Files.write(directory.resolve("manifest.json"), JSON.writeValueAsBytes(manifest));
        Files.writeString(directory.resolve("COMPLETE"), "complete\n");
        return directory;
    }

    private static String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
