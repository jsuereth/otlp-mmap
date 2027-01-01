package com.github.jsuereth.otlp.mmap.transport;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Lock-free rate-limiting wrapper around {@link java.util.logging.Logger} (modeled on
 * upstream {@code opentelemetry-java}'s {@code ThrottlingLogger}).
 *
 * <p>Allows an initial burst of {@link #DEFAULT_RATE_LIMIT_BURST} messages so distinct
 * simultaneous errors surface immediately, then throttles sustained hot-path errors to
 * at most one log record per {@link #DEFAULT_RATE_LIMIT_INTERVAL_NANOS} window with
 * zero heap allocations on suppressed calls.
 */
public final class RateLimitedLogger {

    /** Default minimum interval between sustained throttled log records (5 seconds). */
    public static final long DEFAULT_RATE_LIMIT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(5L);

    /** Default initial burst before sustained rate limiting engages. */
    public static final int DEFAULT_RATE_LIMIT_BURST = 5;

    private final Logger delegate;
    private final long windowNanos;
    private final int burstLimit;
    private final AtomicInteger burstUsed = new AtomicInteger(0);
    private final AtomicLong lastLoggedNanos = new AtomicLong(0L);
    private final AtomicLong suppressedCount = new AtomicLong(0L);

    public RateLimitedLogger(Logger delegate) {
        this(delegate, DEFAULT_RATE_LIMIT_INTERVAL_NANOS, DEFAULT_RATE_LIMIT_BURST);
    }

    public RateLimitedLogger(Logger delegate, long windowNanos, int burstLimit) {
        this.delegate = delegate;
        this.windowNanos = Math.max(1L, windowNanos);
        this.burstLimit = Math.max(1, burstLimit);
    }

    /**
     * Logs a {@link Level#WARNING} message with an optional {@link Throwable}, subject to
     * burst + interval rate limiting. Performs zero allocations when suppressed.
     */
    public void logWarning(String message, Throwable thrown) {
        log(Level.WARNING, message, thrown);
    }

    /**
     * Logs a message at {@code level} with an optional {@link Throwable}, subject to
     * burst + interval rate limiting. Performs zero allocations when suppressed.
     */
    public void log(Level level, String message, Throwable thrown) {
        if (!delegate.isLoggable(level)) {
            return;
        }
        long suppressed = tryAcquire();
        if (suppressed < 0L) {
            return;
        }
        String fullMsg = suppressed > 0L
                ? message + " (suppressed " + suppressed + " similar errors)"
                : message;
        if (thrown != null) {
            delegate.log(level, fullMsg, thrown);
        } else {
            delegate.log(level, fullMsg);
        }
    }

    /**
     * Returns {@code >= 0} (the count of previously suppressed events) if logging is permitted,
     * or {@code -1} if suppressed (zero heap allocation).
     */
    long tryAcquire() {
        long now = System.nanoTime();
        while (true) {
            int used = burstUsed.get();
            if (used >= burstLimit) {
                break;
            }
            if (burstUsed.compareAndSet(used, used + 1)) {
                lastLoggedNanos.set(now);
                return 0L;
            }
        }
        long prev = lastLoggedNanos.get();
        if ((now - prev) >= windowNanos && lastLoggedNanos.compareAndSet(prev, now)) {
            return suppressedCount.getAndSet(0L);
        }
        suppressedCount.incrementAndGet();
        return -1L;
    }
}
