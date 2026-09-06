package dev.mycorrhiza.load;

/**
 * Одна строка raw JSONL = один SCHEDULED logical request, включая loadgen drop.
 * Все offset/timing — наносекунды на одних System.nanoTime часах клиента.
 * null означает «события не было», а не нулевую latency.
 */
public record RequestResult(int id, String requestClass, long scheduledNs, Long sentNs, long endedNs,
                            String outcome, int httpStatus, Long firstContentNs,
                            long maxContentGapNs, int contentEvents, boolean done, boolean finish,
                            long ttftSloMs, long e2eTimeoutMs, long maxAllowedGapMs) {
    public Long dispatchLagNs() { return sentNs == null ? null : Math.max(0, sentNs - scheduledNs); }
    public Long ttftNs() { return firstContentNs == null || sentNs == null ? null : firstContentNs - sentNs; }
    public Long e2eNs() { return sentNs == null ? null : endedNs - sentNs; }

    public boolean sloSuccess() {
        return outcome.equals("completed") && httpStatus == 200 && done && finish && contentEvents > 0
                && ttftNs() != null && ttftNs() >= 0 && ttftNs() <= ttftSloMs * 1_000_000
                && e2eNs() != null && e2eNs() >= ttftNs() && e2eNs() <= e2eTimeoutMs * 1_000_000
                && maxContentGapNs <= maxAllowedGapMs * 1_000_000;
    }

    public static RequestResult dropped(LoadTrace.Request request, long observedNs, String reason) {
        return new RequestResult(request.id(), request.requestClass(), request.scheduledNs(), null, observedNs,
                reason, 0, null, 0, 0, false, false,
                request.ttftSloMs(), request.e2eTimeoutMs(), request.maxContentGapMs());
    }
}
