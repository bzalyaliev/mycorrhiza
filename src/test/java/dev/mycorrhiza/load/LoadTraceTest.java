package dev.mycorrhiza.load;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import org.junit.jupiter.api.Test;

class LoadTraceTest {
    @Test
    void sameSeedProducesIdenticalReplayableTrace() throws Exception {
        var first = LoadTrace.generate("spike", "training", 101, 12000, 3, 0.25);
        assertThat(first).isEqualTo(LoadTrace.generate("spike", "training", 101, 12000, 3, 0.25));
        ObjectMapper json = new ObjectMapper();
        assertThat(json.readValue(json.writeValueAsBytes(first), LoadTrace.class)).isEqualTo(first);
        assertThat(first.requests()).extracting(LoadTrace.Request::requestClass).contains("short", "long");
    }

    @Test
    void arrivalsAreSortedInsideWindowAndSeedChangesSchedule() {
        var first = LoadTrace.generate("normal", "training", 101, 12000, 3, 0.25);
        assertThat(first.requests()).extracting(LoadTrace.Request::scheduledNs).isSorted();
        assertThat(first.requests()).allSatisfy(r -> assertThat(r.scheduledNs()).isBetween(0L, 11_999_999_999L));
        assertThat(first.requests()).isNotEqualTo(LoadTrace.generate("normal", "holdout", 201, 12000, 3, 0.25).requests());
        assertThat(LoadTrace.generate("spike", "training", 101, 12000, 3, 0.25).requests().size()).isGreaterThan(first.requests().size());
    }

    @Test
    void rejectsInvalidParametersAndOversizedTrace() {
        assertThatThrownBy(() -> LoadTrace.generate("normal", "training", 1, 1000, Double.NaN, 0.25)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LoadTrace.generate("normal", "training", 1, 600_000, 1000, 0.25)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LoadTrace(1, "normal", "training", 1, 1000, 1, 0,
                List.of(new LoadTrace.Request(1, 0, "short", 8, 100, 500, 100)))).isInstanceOf(IllegalArgumentException.class);
    }
}
