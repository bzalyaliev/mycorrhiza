package dev.mycorrhiza.load;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Чистая агрегация: итог можно пересчитать из trace.json + requests.jsonl без HTTP. */
public record RunSummary(int schemaVersion, String scenario, String split, long seed, long windowMs,
                         boolean measurementValid, List<String> invalidReasons, long maxDispatchLagMs,
                         Metrics overall, Map<String, Metrics> byClass) {
    public static RunSummary from(LoadTrace trace, List<RequestResult> results, long maxDispatchLagMs,
                                  List<String> externalInvalidReasons) {
        if (results.size() != trace.requests().size()) throw new IllegalArgumentException("Missing scheduled results");
        for (int i = 0; i < results.size(); i++) {
            var result = results.get(i);
            var request = trace.requests().get(i);
            if (result.id() != request.id() || result.scheduledNs() != request.scheduledNs()
                    || !result.requestClass().equals(request.requestClass())
                    || result.ttftSloMs() != request.ttftSloMs() || result.e2eTimeoutMs() != request.e2eTimeoutMs()
                    || result.maxAllowedGapMs() != request.maxContentGapMs()) {
                throw new IllegalArgumentException("Result does not belong to supplied trace");
            }
        }
        List<String> reasons = new ArrayList<>(externalInvalidReasons);
        if (results.isEmpty()) reasons.add("empty_cohort");
        if (results.stream().anyMatch(r -> r.outcome().startsWith("loadgen_"))) reasons.add("loadgen_drop_or_error");
        if (results.stream().anyMatch(r -> r.dispatchLagNs() != null && r.dispatchLagNs() > maxDispatchLagMs * 1_000_000)) {
            reasons.add("dispatch_lag_exceeded");
        }
        Map<String, Metrics> classes = new LinkedHashMap<>();
        for (String name : List.of("short", "long")) classes.put(name, metrics(results.stream()
                .filter(r -> r.requestClass().equals(name)).toList(), trace.windowMs()));
        return new RunSummary(1, trace.scenario(), trace.split(), trace.seed(), trace.windowMs(), reasons.isEmpty(),
                List.copyOf(reasons), maxDispatchLagMs, metrics(results, trace.windowMs()), classes);
    }

    private static Metrics metrics(List<RequestResult> results, long windowMs) {
        long sent = results.stream().filter(r -> r.sentNs() != null).count();
        long http200 = results.stream().filter(r -> r.httpStatus() == 200).count();
        var completed = results.stream().filter(r -> r.outcome().equals("completed")).toList();
        long success = results.stream().filter(RequestResult::sloSuccess).count();
        // Выборка процентилей явно подписана: latency только завершённых ответов
        // не скрывает misses — рядом offered, errors, missing-first-content и G/T.
        return new Metrics(results.size(), sent, http200, completed.size(), success,
                results.stream().filter(r -> r.firstContentNs() == null).count(),
                results.stream().collect(Collectors.groupingBy(RequestResult::outcome, java.util.TreeMap::new, Collectors.counting())),
                results.stream().filter(r -> r.sentNs() != null).collect(Collectors.groupingBy(
                        r -> Integer.toString(r.httpStatus()), java.util.TreeMap::new, Collectors.counting())),
                results.size() * 1000.0 / windowMs, success * 1000.0 / windowMs,
                results.isEmpty() ? null : success / (double) results.size(),
                percentiles(results, RequestResult::dispatchLagNs), percentiles(completed, RequestResult::ttftNs),
                percentiles(completed, RequestResult::e2eNs),
                percentiles(results.stream().filter(r -> r.contentEvents() >= 2).toList(), RequestResult::maxContentGapNs));
    }

    public record Metrics(long offered, long sent, long http200, long completed, long sloSuccess,
                          long withoutFirstContent, Map<String, Long> outcomes, Map<String, Long> httpStatuses,
                          double offeredRps, double cohortSloGoodputRps, Double offeredSloSuccess,
                          Percentiles dispatchLagMs, Percentiles completedTtftMs, Percentiles completedE2eMs,
                          Percentiles perRequestMaxContentGapMs) {}

    public record Percentiles(int samples, Double p50, Double p95, Double p99, Double max) {}

    private static Percentiles percentiles(List<RequestResult> results, Function<RequestResult, Long> metric) {
        var values = results.stream().map(metric).filter(Objects::nonNull).sorted().toList();
        return new Percentiles(values.size(), percentile(values, 0.50), percentile(values, 0.95),
                percentile(values, 0.99), values.isEmpty() ? null : values.getLast() / 1_000_000.0);
    }

    private static Double percentile(List<Long> values, double quantile) {
        // Nearest rank. Для пустой выборки N/A (JSON null), не выдуманный 0 ms.
        return values.isEmpty() ? null : values.get(Math.max(0, (int) Math.ceil(quantile * values.size()) - 1)) / 1_000_000.0;
    }
}
