package com.github.jsuereth.otlp.mmap.otel;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Lock-free rate-limiting wrapper around {@link java.util.logging.Logger} (analogous to
 * upstream {@code opentelemetry-java}'s {@code ThrottlingLogger}) so repeated per-record
 * write errors (such as dictionary saturation) surface immediately without flooding stderr.
 */
final class RateLimitedLogger {

    private static final long DEFAULT_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(5L);

    private final Logger delegate;
    private final long windowNanos;
    private final AtomicLong lastLoggedNanos = new AtomicLong(0L);
    private final AtomicLong suppressedCount = new AtomicLong(0L);

    RateLimitedLogger(Logger delegate) {
        this(delegate, DEFAULT_WINDOW_NANOS);
    }

    RateLimitedLogger(Logger delegate, long windowNanos) {
        this.delegate = delegate;
        this.windowNanos = windowNanos;
    }

    void logWarning(String message, Throwable thrown) {
        if (!delegate.isLoggable(Level.WARNING)) {
            return;
        }
        long now = System.nanoTime();
        long prev = lastLoggedNanos.get();
        if (prev == 0L || (now - prev) >= windowNanos) {
            if (lastLoggedNanos.compareAndSet(prev, now)) {
                long suppressed = suppressedCount.getAndSet(0L);
                String fullMsg = suppressed > 0L
                        ? message + " (suppressed " + suppressed + " similar errors)"
                        : message;
                if (delegate.isLoggable(Level.FINE)) {
                    delegate.log(Level.WARNING, fullMsg, thrown);
                } else {
                    delegate.log(Level.WARNING, fullMsg + ": " + thrown);
                }
                return;
            }
        }
        suppressedCount.incrementAndGet();
    }
}
