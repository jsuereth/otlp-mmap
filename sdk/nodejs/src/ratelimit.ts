import { diag } from '@opentelemetry/api';

/** Default minimum interval between sustained throttled hot-path diag logs (5 seconds). */
export const DEFAULT_ERROR_LOG_INTERVAL_MS = 5_000;

/** Default initial burst of hot-path diag logs before sustained throttling engages. */
export const DEFAULT_ERROR_LOG_BURST = 5;

/**
 * Lightweight monotonic rate limiter wrapping `@opentelemetry/api`'s `diag` logger
 * (modeled on upstream OpenTelemetry's `ThrottlingLogger`).
 *
 * Allows an initial burst of `burstLimit` messages so distinct simultaneous failures
 * surface immediately, then throttles sustained hot-path errors to at most one log per
 * `intervalMs` with zero allocations on suppressed calls.
 */
export class DiagRateLimiter {
  private readonly intervalMs: number;
  private readonly burstLimit: number;
  private burstUsed = 0;
  private lastEmitMs = 0;
  private suppressed = 0;

  constructor(
    intervalMs = DEFAULT_ERROR_LOG_INTERVAL_MS,
    burstLimit = DEFAULT_ERROR_LOG_BURST,
  ) {
    this.intervalMs = Math.max(1, intervalMs);
    this.burstLimit = Math.max(1, burstLimit);
  }

  /**
   * Returns `>= 0` (previously suppressed count) when logging is allowed, or `-1`
   * when suppressed (zero allocations).
   */
  tryAcquire(): number {
    const now = performance.now();
    if (this.burstUsed < this.burstLimit) {
      this.burstUsed++;
      this.lastEmitMs = now;
      return 0;
    }
    if (now - this.lastEmitMs >= this.intervalMs) {
      this.lastEmitMs = now;
      const sup = this.suppressed;
      this.suppressed = 0;
      return sup;
    }
    this.suppressed++;
    return -1;
  }

  error(message: string, err?: unknown): void {
    const sup = this.tryAcquire();
    if (sup < 0) return;
    const msg = sup > 0 ? `${message} (suppressed ${sup} similar errors)` : message;
    if (err !== undefined) {
      diag.error(msg, err);
    } else {
      diag.error(msg);
    }
  }

  warn(message: string, err?: unknown): void {
    const sup = this.tryAcquire();
    if (sup < 0) return;
    const msg = sup > 0 ? `${message} (suppressed ${sup} similar errors)` : message;
    if (err !== undefined) {
      diag.warn(msg, err);
    } else {
      diag.warn(msg);
    }
  }

  debug(message: string, err?: unknown): void {
    const sup = this.tryAcquire();
    if (sup < 0) return;
    const msg = sup > 0 ? `${message} (suppressed ${sup} similar errors)` : message;
    if (err !== undefined) {
      diag.debug(msg, err);
    } else {
      diag.debug(msg);
    }
  }
}
