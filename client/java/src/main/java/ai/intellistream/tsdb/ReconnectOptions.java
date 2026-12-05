// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Automatic reconnect and exponential backoff policy with symmetric jitter.
 *
 * <p>Disabled by default on a standalone {@link TsdbClient} so existing callers observing {@link TsdbClient#isOpen()}
 * keep exact legacy behavior; enable it with {@link ConnectOptions#reconnect(ReconnectOptions)}. Enabled by default on
 * {@link TsdbClusterClient}.
 *
 * <p>Safety rule: read and idempotent calls automatically reconnect and retry on I/O failure before any reply chunk has
 * been delivered. Write calls transparently reconnect if the connection was already broken <em>before</em> sending,
 * but never silently duplicate an in-flight write whose server-side outcome is uncertain.
 */
public final class ReconnectOptions {
    private static final ReconnectOptions DISABLED =
            new ReconnectOptions(false, Duration.ofMillis(50), Duration.ofSeconds(5), 5, 0.2);
    private static final ReconnectOptions ENABLED =
            new ReconnectOptions(true, Duration.ofMillis(50), Duration.ofSeconds(5), 5, 0.2);

    private final boolean enabled;
    private final Duration initialBackoff;
    private final Duration maxBackoff;
    private final int maxAttempts;
    private final double jitter;

    private ReconnectOptions(boolean enabled, Duration initialBackoff, Duration maxBackoff, int maxAttempts,
            double jitter) {
        this.enabled = enabled;
        this.initialBackoff = initialBackoff;
        this.maxBackoff = maxBackoff;
        this.maxAttempts = maxAttempts;
        this.jitter = jitter;
    }

    /**
     * Automatic reconnect disabled (default for standalone {@link TsdbClient}).
     *
     * @return disabled reconnect options
     */
    public static ReconnectOptions disabled() {
        return DISABLED;
    }

    /**
     * Automatic reconnect enabled with defaults: 50 ms initial backoff, 5 s max backoff, 5 attempts, 20% jitter.
     *
     * @return enabled reconnect options
     */
    public static ReconnectOptions enabled() {
        return ENABLED;
    }

    /**
     * Enables or disables automatic reconnect while keeping the configured backoff parameters.
     *
     * @param enabled whether automatic reconnect is active
     * @return updated reconnect options
     */
    public ReconnectOptions setEnabled(boolean enabled) {
        return new ReconnectOptions(enabled, initialBackoff, maxBackoff, maxAttempts, jitter);
    }

    /**
     * Sets the initial delay before the first reconnect retry.
     *
     * @param backoff non-negative duration
     * @return updated reconnect options
     */
    public ReconnectOptions initialBackoff(Duration backoff) {
        if (Objects.requireNonNull(backoff, "backoff").isNegative())
            throw new IllegalArgumentException("negative backoff " + backoff);
        return new ReconnectOptions(enabled, backoff, maxBackoff, maxAttempts, jitter);
    }

    /**
     * Sets the maximum delay cap for exponential backoff.
     *
     * @param backoff non-negative duration
     * @return updated reconnect options
     */
    public ReconnectOptions maxBackoff(Duration backoff) {
        if (Objects.requireNonNull(backoff, "backoff").isNegative())
            throw new IllegalArgumentException("negative maxBackoff " + backoff);
        return new ReconnectOptions(enabled, initialBackoff, backoff, maxAttempts, jitter);
    }

    /**
     * Sets the maximum number of reconnect attempts per failure.
     *
     * @param attempts at least 1
     * @return updated reconnect options
     */
    public ReconnectOptions maxAttempts(int attempts) {
        if (attempts < 1)
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        return new ReconnectOptions(enabled, initialBackoff, maxBackoff, attempts, jitter);
    }

    /**
     * Sets the symmetric jitter fraction in {@code [0.0, 1.0]} (default {@code 0.2} for ±20%).
     *
     * @param jitter jitter fraction between 0.0 and 1.0 inclusive
     * @return updated reconnect options
     */
    public ReconnectOptions jitter(double jitter) {
        if (Double.isNaN(jitter) || jitter < 0.0 || jitter > 1.0)
            throw new IllegalArgumentException("jitter must be in [0.0, 1.0]: " + jitter);
        return new ReconnectOptions(enabled, initialBackoff, maxBackoff, maxAttempts, jitter);
    }

    /**
     * Returns whether automatic reconnect is enabled.
     *
     * @return {@code true} if enabled
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Returns the initial backoff duration.
     *
     * @return initial backoff
     */
    public Duration initialBackoff() {
        return initialBackoff;
    }

    /**
     * Returns the maximum backoff duration.
     *
     * @return maximum backoff
     */
    public Duration maxBackoff() {
        return maxBackoff;
    }

    /**
     * Returns the maximum reconnect attempts per failure.
     *
     * @return maximum attempts
     */
    public int maxAttempts() {
        return maxAttempts;
    }

    /**
     * Returns the jitter fraction in {@code [0.0, 1.0]}.
     *
     * @return jitter fraction
     */
    public double jitter() {
        return jitter;
    }

    /** Computes exponential backoff delay in milliseconds for 0-based {@code attempt}. */
    long delayMillis(int attempt) {
        double base = initialBackoff.toNanos() / 1_000_000.0;
        double cap = maxBackoff.toNanos() / 1_000_000.0;
        double exp = base * Math.pow(2.0, Math.min(attempt, 20));
        double d = Math.min(exp, cap);
        if (jitter > 0.0 && d > 0.0) {
            double r = ThreadLocalRandom.current().nextDouble();
            d *= 1.0 + (r * 2.0 - 1.0) * jitter;
        }
        return Math.max(0L, Math.round(d));
    }

    @Override
    public String toString() {
        return "ReconnectOptions[enabled=" + enabled + ", initialBackoff=" + initialBackoff
                + ", maxBackoff=" + maxBackoff + ", maxAttempts=" + maxAttempts + ", jitter=" + jitter + "]";
    }
}
