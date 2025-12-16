/**
 * Challenge 02: Rate Limiter
 *
 * Build a token bucket rate limiter using queues:
 * - Configurable rate limits (requests per time window)
 * - Queue requests when limit exceeded
 * - Support for different rate limit tiers
 *
 * This challenge focuses on Queue.bounded and timing.
 */

import { Effect, Queue, Fiber, Option, Duration } from "effect";

// =============================================================================
// Types
// =============================================================================

export interface RateLimitConfig {
  readonly maxRequests: number;
  readonly windowMs: number; // Time window in milliseconds
}

export interface RateLimitedRequest<A> {
  readonly id: string;
  readonly execute: () => Effect.Effect<A>;
}

export interface RateLimiterStats {
  readonly totalRequests: number;
  readonly acceptedRequests: number;
  readonly queuedRequests: number;
  readonly droppedRequests: number;
}

// =============================================================================
// Challenge: Implement the Rate Limiter
// =============================================================================

/**
 * Create a rate limiter with the following requirements:
 *
 * 1. Token Bucket:
 *    - Start with `maxRequests` tokens
 *    - Refill tokens over time (1 token per windowMs/maxRequests ms)
 *    - Each request consumes 1 token
 *
 * 2. Request Queue:
 *    - When no tokens available, queue the request
 *    - Process queued requests when tokens become available
 *    - Bounded queue (configurable max queue size)
 *
 * 3. Request Handling:
 *    - execute: Submit a request for rate-limited execution
 *    - Returns the result when the request is eventually processed
 *
 * 4. Statistics:
 *    - Track total, accepted, queued, and dropped requests
 *
 * Hints:
 * - Use a sliding queue for token management
 * - Use bounded queue for pending requests
 * - Fork a refill fiber that adds tokens periodically
 */

/**
 * Main challenge: Implement the rate limiter
 */
export const createRateLimiter = (
  config: RateLimitConfig,
  maxQueueSize: number
): Effect.Effect<{
  readonly execute: <A>(
    request: RateLimitedRequest<A>
  ) => Effect.Effect<A, Error>;
  readonly getStats: () => Effect.Effect<RateLimiterStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> => {
  // TODO: Implement
  //
  // Structure:
  // 1. Create a token queue (use bounded or sliding for token bucket)
  // 2. Create a pending requests queue
  // 3. Track statistics
  // 4. Fork a token refill fiber
  // 5. Fork a request processor fiber
  // 6. Return control interface

  return Effect.succeed({
    execute: <A>(_request: RateLimitedRequest<A>): Effect.Effect<A, Error> =>
      Effect.fail(new Error("Not implemented")),
    getStats: () =>
      Effect.succeed({
        totalRequests: 0,
        acceptedRequests: 0,
        queuedRequests: 0,
        droppedRequests: 0,
      }),
    shutdown: () => Effect.void,
  });
};

// =============================================================================
// Reference Solution (collapsed for self-study)
// =============================================================================
// Uncomment to see the solution:
/*
export const createRateLimiterSolution = (
  config: RateLimitConfig,
  maxQueueSize: number
): Effect.Effect<{
  readonly execute: <A>(
    request: RateLimitedRequest<A>
  ) => Effect.Effect<A, Error>;
  readonly getStats: () => Effect.Effect<RateLimiterStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> =>
  Effect.gen(function* () {
    // Token bucket - sliding queue drops oldest when full
    const tokenBucket = yield* Queue.sliding<symbol>(config.maxRequests);

    // Pending requests queue
    interface PendingRequest {
      readonly request: RateLimitedRequest<unknown>;
      readonly resolve: (result: unknown) => void;
      readonly reject: (error: Error) => void;
    }
    const pendingQueue = yield* Queue.dropping<PendingRequest>(maxQueueSize);

    // Stats
    const stats = {
      totalRequests: 0,
      acceptedRequests: 0,
      queuedRequests: 0,
      droppedRequests: 0,
    };

    let isShuttingDown = false;

    // Fill initial tokens
    for (let i = 0; i < config.maxRequests; i++) {
      yield* Queue.offer(tokenBucket, Symbol("token"));
    }

    // Token refill rate
    const refillInterval = Math.floor(config.windowMs / config.maxRequests);

    // Token refill fiber
    const refillFiber = yield* Effect.fork(
      Effect.gen(function* () {
        while (!isShuttingDown) {
          yield* Effect.sleep(Duration.millis(refillInterval));
          yield* Queue.offer(tokenBucket, Symbol("token"));
        }
      })
    );

    // Request processor fiber
    const processorFiber = yield* Effect.fork(
      Effect.gen(function* () {
        while (!isShuttingDown) {
          const maybePending = yield* Queue.poll(pendingQueue);

          if (Option.isSome(maybePending)) {
            const pending = maybePending.value;

            // Wait for a token
            yield* Queue.take(tokenBucket);

            // Execute the request
            const result = yield* Effect.catchAll(
              pending.request.execute(),
              (error) =>
                Effect.gen(function* () {
                  pending.reject(
                    error instanceof Error ? error : new Error(String(error))
                  );
                  return null;
                })
            );

            if (result !== null) {
              pending.resolve(result);
            }

            stats.acceptedRequests++;
          } else {
            yield* Effect.sleep("10 millis");
          }
        }
      })
    );

    return {
      execute: <A>(request: RateLimitedRequest<A>): Effect.Effect<A, Error> =>
        Effect.async<A, Error>((resume) => {
          stats.totalRequests++;

          const pending: PendingRequest = {
            request: request as RateLimitedRequest<unknown>,
            resolve: (result) => resume(Effect.succeed(result as A)),
            reject: (error) => resume(Effect.fail(error)),
          };

          // Try to queue the request
          Effect.runPromise(Queue.offer(pendingQueue, pending)).then(
            (added) => {
              if (added) {
                stats.queuedRequests++;
              } else {
                stats.droppedRequests++;
                resume(Effect.fail(new Error("Rate limit exceeded, request dropped")));
              }
            }
          );
        }),

      getStats: () => Effect.succeed({ ...stats }),

      shutdown: () =>
        Effect.gen(function* () {
          isShuttingDown = true;
          yield* Queue.shutdown(tokenBucket);
          yield* Queue.shutdown(pendingQueue);
          yield* Fiber.interrupt(refillFiber);
          yield* Fiber.interrupt(processorFiber);
        }),
    };
  });
*/

// =============================================================================
// Test your implementation
// =============================================================================
export const testRateLimiter = Effect.gen(function* () {
  // Create rate limiter: 5 requests per 1000ms, max queue 10
  const limiter = yield* createRateLimiter(
    { maxRequests: 5, windowMs: 1000 },
    10
  );

  const results: string[] = [];

  // Submit 10 requests rapidly
  const requests = Array.from({ length: 10 }, (_, i) => ({
    id: `req-${i + 1}`,
    execute: () =>
      Effect.gen(function* () {
        yield* Effect.log(`Executing request ${i + 1}`);
        return `result-${i + 1}`;
      }),
  }));

  // Execute all requests concurrently
  const fibers = yield* Effect.all(
    requests.map((req) =>
      Effect.fork(
        Effect.gen(function* () {
          const result = yield* Effect.catchAll(limiter.execute(req), (e) =>
            Effect.succeed(`error: ${e.message}`)
          );
          results.push(result);
        })
      )
    )
  );

  // Wait for some to complete
  yield* Effect.sleep("500 millis");

  // Check stats
  const stats = yield* limiter.getStats();
  yield* Effect.log(`Stats: ${JSON.stringify(stats)}`);

  // Wait for more
  yield* Effect.sleep("1000 millis");

  // Shutdown
  yield* limiter.shutdown();

  return { stats, results };
});

// Uncomment to run:
// Effect.runPromise(testRateLimiter).then(console.log).catch(console.error);
