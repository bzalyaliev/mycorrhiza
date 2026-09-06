package dev.mycorrhiza.load;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;

/** Неизменяемое расписание: генерируется ДО сети и сохраняется для точного replay. */
public record LoadTrace(int version, String scenario, String split, long seed, long windowMs,
                        double baseRps, double longFraction, List<Request> requests) {
    public LoadTrace {
        requests = List.copyOf(requests);
        if (version != 1 || !Set.of("normal", "ramp", "spike").contains(scenario)
                || !Set.of("training", "holdout").contains(split)
                || windowMs < 100 || windowMs > 600_000 || requests.size() > 20_000
                || !Double.isFinite(baseRps) || baseRps <= 0 || baseRps > 1000
                || !Double.isFinite(longFraction) || longFraction < 0 || longFraction > 1) {
            throw new IllegalArgumentException("Invalid trace parameters");
        }
        long previous = -1;
        for (int i = 0; i < requests.size(); i++) {
            Request request = requests.get(i);
            if (request.id() != i || request.scheduledNs() < previous || request.scheduledNs() >= windowMs * 1_000_000) {
                throw new IllegalArgumentException("Trace must have sequential IDs and sorted arrivals inside its window");
            }
            previous = request.scheduledNs();
        }
    }

    public record Request(int id, long scheduledNs, String requestClass, int maxTokens,
                          long ttftSloMs, long e2eTimeoutMs, long maxContentGapMs) {
        public Request {
            if (id < 0 || scheduledNs < 0 || !Set.of("short", "long").contains(requestClass)
                    || maxTokens < 1 || maxTokens > 1024 || ttftSloMs < 1
                    || e2eTimeoutMs < ttftSloMs || e2eTimeoutMs > 60_000 || maxContentGapMs < 1) {
                throw new IllegalArgumentException("Invalid request profile");
            }
        }
    }

    public static LoadTrace generate(String scenario, String split, long seed, long windowMs,
                                     double baseRps, double longFraction) {
        // Проверяем параметры прежде, чем попасть в цикл генерации.
        new LoadTrace(1, scenario, split, seed, windowMs, baseRps, longFraction, List.of());
        SplittableRandom arrivals = new SplittableRandom(seed);
        SplittableRandom classes = new SplittableRandom(seed ^ 0x5DEECE66DL);
        List<Request> requests = new ArrayList<>();
        double[] multipliers = switch (scenario) {
            case "normal" -> new double[] {1, 1, 1};
            case "ramp" -> new double[] {0.5, 1.5, 3};
            case "spike" -> new double[] {1, 6, 1};
            default -> throw new IllegalArgumentException("Unknown scenario");
        };
        for (int segment = 0; segment < multipliers.length; segment++) {
            double start = windowMs * segment / 3000.0;
            double end = windowMs * (segment + 1) / 3000.0;
            double time = start;
            while (true) {
                // Exponential inter-arrival times: независимый Poisson-поток
                // внутри сегмента, не «следующий запрос после ответа предыдущего».
                time += -Math.log1p(-arrivals.nextDouble()) / (baseRps * multipliers[segment]);
                if (time >= end) break;
                if (requests.size() == 20_000) throw new IllegalArgumentException("Trace exceeds 20000 requests");
                boolean longer = classes.nextDouble() < longFraction;
                requests.add(new Request(requests.size(), (long) (time * 1_000_000_000),
                        longer ? "long" : "short", longer ? 48 : 8,
                        longer ? 1200 : 800, longer ? 12_000 : 5000, 500));
            }
        }
        return new LoadTrace(1, scenario, split, seed, windowMs, baseRps, longFraction, requests);
    }
}
