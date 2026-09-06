package dev.mycorrhiza.load;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class RunSummaryTest {
    @Test
    void failuresAndGeneratorDropsRemainInOfferedDenominator() {
        var trace = trace(4);
        var results = List.of(result(0, "completed", 200, true, 1, 50, 100, 20),
                result(1, "http_error", 429, false, 0, null, 50, 0),
                result(2, "incomplete", 200, false, 1, 50, 100, 0),
                RequestResult.dropped(trace.requests().get(3), 100_000_000, "loadgen_capacity_drop"));
        var summary = RunSummary.from(trace, results, 50, List.of());
        assertThat(summary.overall().offered()).isEqualTo(4);
        assertThat(summary.overall().sent()).isEqualTo(3);
        assertThat(summary.overall().sloSuccess()).isEqualTo(1);
        assertThat(summary.overall().cohortSloGoodputRps()).isEqualTo(0.5); // G=1, T=2 s, не 100 ms ответа.
        assertThat(summary.overall().offeredSloSuccess()).isEqualTo(0.25);
        assertThat(summary.measurementValid()).isFalse();
        assertThat(summary.overall().completedTtftMs().samples()).isEqualTo(1);
    }

    @Test
    void completionWithoutMeetingTtftE2eOrGapDoesNotIncreaseGoodput() {
        var results = List.of(result(0, "completed", 200, true, 2, 201, 250, 20),
                result(1, "completed", 200, true, 2, 100, 501, 20),
                result(2, "completed", 200, true, 2, 100, 250, 101));
        var summary = RunSummary.from(trace(3), results, 50, List.of());
        assertThat(summary.measurementValid()).isTrue(); // Плохое SLO != неисправный loadgen.
        assertThat(summary.overall().completed()).isEqualTo(3);
        assertThat(summary.overall().sloSuccess()).isZero();
        assertThat(summary.byClass().get("long").offeredSloSuccess()).isNull();
        assertThat(summary.byClass().get("long").completedTtftMs().p95()).isNull();
    }

    @Test
    void observedDispatchLagInvalidatesEvenCompletedRun() {
        var request = trace(1).requests().getFirst();
        var result = new RequestResult(0, "short", 0, 100_000_000L, 200_000_000L,
                "completed", 200, 150_000_000L, 0, 1, true, true,
                request.ttftSloMs(), request.e2eTimeoutMs(), request.maxContentGapMs());
        var summary = RunSummary.from(trace(1), List.of(result), 50, List.of());
        assertThat(summary.measurementValid()).isFalse();
        assertThat(summary.invalidReasons()).contains("dispatch_lag_exceeded");
    }

    @Test
    void missingRowsOrDifferentSloCannotBeSilentlyAggregated() {
        assertThatThrownBy(() -> RunSummary.from(trace(2), List.of(), 50, List.of())).isInstanceOf(IllegalArgumentException.class);
        var empty = RunSummary.from(trace(0), List.of(), 50, List.of());
        assertThat(empty.overall().offeredSloSuccess()).isNull();
        assertThat(empty.invalidReasons()).contains("empty_cohort");
    }

    static LoadTrace trace(int count) {
        return new LoadTrace(1, "normal", "training", 101, 2000, 1, 0,
                java.util.stream.IntStream.range(0, count).mapToObj(id -> new LoadTrace.Request(id, 0, "short", 8, 200, 500, 100)).toList());
    }

    private static RequestResult result(int id, String outcome, int status, boolean done, int contentEvents,
                                         Integer ttftMs, int e2eMs, int maxGapMs) {
        return new RequestResult(id, "short", 0, 0L, e2eMs * 1_000_000L, outcome, status,
                ttftMs == null ? null : ttftMs * 1_000_000L, maxGapMs * 1_000_000L, contentEvents, done, done, 200, 500, 100);
    }
}
