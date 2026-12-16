package io.kestra.plugin.ansible;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.utils.Await;

/**
 * {@code TestsUtils.awaitLog} silently gives up after 1s and returns null, which is racy on a loaded
 * runner: the log is emitted but reaches the queue subscriber later. This helper waits for real and
 * fails with a clear message on timeout.
 */
public final class LogAwait {
    private static final Duration SLEEP = Duration.ofMillis(50);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private LogAwait() {
    }

    public static LogEntry awaitLog(List<LogEntry> logs, Predicate<LogEntry> matcher) {
        try {
            Await.until(() -> List.copyOf(logs).stream().anyMatch(matcher), SLEEP, TIMEOUT);
        } catch (TimeoutException e) {
            throw new AssertionError("No log matching the expected predicate within " + TIMEOUT + ", got " + logs.size() + " log(s)", e);
        }
        return List.copyOf(logs).stream().filter(matcher).findFirst().orElseThrow();
    }
}
