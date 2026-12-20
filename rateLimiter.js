/**
 * In-memory rate limiter for a single Node.js process.
 *
 * Example:
 * const limiter = new RateLimiter({
 *   strategy: "sliding-window",
 *   windowMs: 60_000,
 *   limit: 100,
 * });
 * const result = await limiter.consume("client-1", "chat-completions");
 */

class AsyncMutex {
  constructor() {
    this.tail = Promise.resolve();
  }

  async runExclusive(action) {
    let release;
    const previous = this.tail;
    this.tail = new Promise((resolve) => { release = resolve; });
    await previous;
    try {
      return action();
    } finally {
      release();
    }
  }
}

class RateLimiter {
  /**
   * @param {object} options
   * @param {"sliding-window"|"token-bucket"} options.strategy
   * @param {number} [options.limit] Maximum requests in a sliding window.
   * @param {number} [options.windowMs] Sliding-window length.
   * @param {number} [options.capacity] Token-bucket capacity.
   * @param {number} [options.refillRate] Tokens restored per second.
   * @param {() => number} [options.now] Clock function returning milliseconds.
   */
  constructor(options = {}) {
    const strategy = options.strategy || "sliding-window";
    if (!["sliding-window", "token-bucket"].includes(strategy)) {
      throw new TypeError('strategy must be "sliding-window" or "token-bucket"');
    }

    this.strategy = strategy;
    this.now = options.now || Date.now;
    this.limit = options.limit ?? 10;
    this.windowMs = options.windowMs ?? 60_000;
    this.capacity = options.capacity ?? this.limit;
    this.refillRate = options.refillRate ?? 1; // tokens per second

    if (strategy === "sliding-window" && (!positive(this.limit) || !positive(this.windowMs))) {
      throw new RangeError("limit and windowMs must be positive numbers");
    }
    if (strategy === "token-bucket" && (!positive(this.capacity) || !positive(this.refillRate))) {
      throw new RangeError("capacity and refillRate must be positive numbers");
    }

    this.states = new Map();
    this.statistics = { accepted: 0, rejected: 0 };
    this.mutex = new AsyncMutex();
  }

  /** Atomically check and record a request for one client/resource pair. */
  async consume(clientId, resource, cost = 1) {
    if (clientId == null || resource == null || String(clientId) === "" || String(resource) === "") {
      throw new TypeError("clientId and resource are required");
    }
    if (!positive(cost)) throw new RangeError("cost must be a positive number");
    if (this.strategy === "sliding-window" && !Number.isInteger(cost)) {
      throw new RangeError("sliding-window cost must be a whole number");
    }

    return this.mutex.runExclusive(() => {
      const key = JSON.stringify([String(clientId), String(resource)]);
      const now = this.now();
      let state = this.states.get(key);
      if (!state) {
        state = this.strategy === "sliding-window"
          ? { timestamps: [] }
          : { tokens: this.capacity, updatedAt: now };
        this.states.set(key, state);
      }

      const result = this.strategy === "sliding-window"
        ? this.consumeSlidingWindow(state, now, cost)
        : this.consumeTokenBucket(state, now, cost);

      if (result.allowed) this.statistics.accepted++;
      else this.statistics.rejected++;
      return { ...result, clientId: String(clientId), resource: String(resource), strategy: this.strategy };
    });
  }

  consumeSlidingWindow(state, now, cost) {
    const cutoff = now - this.windowMs;
    // Entries at the cutoff have completed their full window and no longer count.
    while (state.timestamps.length && state.timestamps[0] <= cutoff) state.timestamps.shift();

    const used = state.timestamps.length;
    const remaining = Math.max(0, this.limit - used - (used + cost <= this.limit ? cost : 0));
    const allowed = used + cost <= this.limit;
    let retryAfterMs = 0;

    if (allowed) {
      for (let i = 0; i < cost; i++) state.timestamps.push(now);
    } else if (cost > this.limit) {
      // This request can never fit in the configured window.
      retryAfterMs = null;
    } else if (state.timestamps.length) {
      // Earliest time enough old requests expire to make room for this cost.
      const requiredExpirations = used + cost - this.limit;
      retryAfterMs = Math.max(0, state.timestamps[requiredExpirations - 1] + this.windowMs - now);
    } else {
      retryAfterMs = this.windowMs;
    }

    return { allowed, remaining, retryAfterMs };
  }

  consumeTokenBucket(state, now, cost) {
    const elapsedMs = Math.max(0, now - state.updatedAt);
    state.tokens = Math.min(this.capacity, state.tokens + elapsedMs * this.refillRate / 1000);
    state.updatedAt = Math.max(state.updatedAt, now);

    const allowed = state.tokens >= cost;
    if (allowed) state.tokens -= cost;
    const remaining = Math.max(0, Math.floor(state.tokens * 1_000_000) / 1_000_000);
    const retryAfterMs = allowed ? 0 : cost > this.capacity
      ? null
      : Math.ceil((cost - state.tokens) / this.refillRate * 1000);
    return { allowed, remaining, retryAfterMs };
  }

  /** Return a copy so callers cannot alter the limiter's counters. */
  async getStats() {
    return this.mutex.runExclusive(() => ({
      ...this.statistics,
      total: this.statistics.accepted + this.statistics.rejected,
      trackedClientResources: this.states.size,
    }));
  }
}

function positive(value) {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}

module.exports = { RateLimiter };
