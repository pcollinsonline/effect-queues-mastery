/**
 * Lesson 02: Creating Different Queue Types - Examples
 *
 * This file demonstrates the four queue types and their behaviors.
 */

import { Effect, Queue, Fiber } from "effect";

// =============================================================================
// Example 1: Bounded Queue - Back-pressure Demonstration
// =============================================================================

/**
 * Demonstrates that bounded queues apply back-pressure when full.
 * The offer operation suspends until space is available.
 */
export const boundedBackPressure = Effect.gen(function* () {
  // Create a queue that can only hold 2 items
  const queue = yield* Queue.bounded<string>(2);

  yield* Queue.offer(queue, "first");
  yield* Queue.offer(queue, "second");
  // Queue is now full!

  // Fork the third offer - it will suspend
  const fiber = yield* Effect.fork(Queue.offer(queue, "third"));

  // Take one item to make room
  const taken = yield* Queue.take(queue);

  // Now the forked offer can complete
  yield* Fiber.join(fiber);

  return {
    taken, // "first"
    finalSize: yield* Queue.size(queue), // 2
  };
});

// =============================================================================
// Example 2: Unbounded Queue - No Limits
// =============================================================================

/**
 * Demonstrates that unbounded queues never block on offer.
 */
export const unboundedNoLimits = Effect.gen(function* () {
  const queue = yield* Queue.unbounded<number>();

  // Add many items without any blocking
  for (let i = 0; i < 1000; i++) {
    yield* Queue.offer(queue, i);
  }

  return yield* Queue.size(queue); // 1000
});

// =============================================================================
// Example 3: Dropping Queue - New Items Discarded
// =============================================================================

/**
 * Demonstrates that dropping queues discard new items when full.
 * Old items are preserved.
 */
export const droppingBehavior = Effect.gen(function* () {
  const queue = yield* Queue.dropping<string>(3);

  // Add items up to capacity
  yield* Queue.offer(queue, "A");
  yield* Queue.offer(queue, "B");
  yield* Queue.offer(queue, "C");

  // These will be dropped (queue is full)
  yield* Queue.offer(queue, "D");
  yield* Queue.offer(queue, "E");

  // Take all items
  const items: string[] = [];
  for (let i = 0; i < 3; i++) {
    items.push(yield* Queue.take(queue));
  }

  return items; // ["A", "B", "C"] - D and E were dropped
});

// =============================================================================
// Example 4: Sliding Queue - Old Items Removed
// =============================================================================

/**
 * Demonstrates that sliding queues remove old items to make room for new ones.
 */
export const slidingBehavior = Effect.gen(function* () {
  const queue = yield* Queue.sliding<string>(3);

  // Add items up to capacity
  yield* Queue.offer(queue, "A");
  yield* Queue.offer(queue, "B");
  yield* Queue.offer(queue, "C");

  // These will push out old items
  yield* Queue.offer(queue, "D"); // A is removed
  yield* Queue.offer(queue, "E"); // B is removed

  // Take all items
  const items: string[] = [];
  for (let i = 0; i < 3; i++) {
    items.push(yield* Queue.take(queue));
  }

  return items; // ["C", "D", "E"] - A and B were slid out
});

// =============================================================================
// Example 5: Comparing All Queue Types
// =============================================================================

/**
 * Side-by-side comparison of all queue types with the same operations.
 */
export const compareAllTypes = Effect.gen(function* () {
  // Helper to fill a queue and try to add more
  const fillAndOverflow = <A>(
    queue: Queue.Queue<A>,
    items: readonly A[]
  ): Effect.Effect<readonly A[]> =>
    Effect.gen(function* () {
      for (const item of items) {
        yield* Queue.offer(queue, item);
      }
      const result: A[] = [];
      const size = yield* Queue.size(queue);
      for (let i = 0; i < size; i++) {
        result.push(yield* Queue.take(queue));
      }
      return result;
    });

  const items = [1, 2, 3, 4, 5]; // 5 items for capacity-3 queues

  // Dropping: keeps [1, 2, 3]
  const droppingQueue = yield* Queue.dropping<number>(3);
  const droppingResult = yield* fillAndOverflow(droppingQueue, items);

  // Sliding: keeps [3, 4, 5]
  const slidingQueue = yield* Queue.sliding<number>(3);
  const slidingResult = yield* fillAndOverflow(slidingQueue, items);

  // Unbounded: keeps all
  const unboundedQueue = yield* Queue.unbounded<number>();
  const unboundedResult = yield* fillAndOverflow(unboundedQueue, items);

  return {
    dropping: droppingResult, // [1, 2, 3]
    sliding: slidingResult, // [3, 4, 5]
    unbounded: unboundedResult, // [1, 2, 3, 4, 5]
  };
});

// =============================================================================
// Example 6: Real-World Scenario - Event Sampling
// =============================================================================

/**
 * Demonstrates using a dropping queue for event sampling.
 * Only the first N events are kept.
 */
interface ClickEvent {
  readonly x: number;
  readonly y: number;
  readonly timestamp: number;
}

export const eventSampling = Effect.gen(function* () {
  // Only keep first 5 click events
  const sampleQueue = yield* Queue.dropping<ClickEvent>(5);

  // Simulate many click events
  for (let i = 0; i < 20; i++) {
    yield* Queue.offer(sampleQueue, {
      x: i * 10,
      y: i * 5,
      timestamp: Date.now() + i,
    });
  }

  // Get the sampled events
  const sampled: ClickEvent[] = [];
  const size = yield* Queue.size(sampleQueue);
  for (let i = 0; i < size; i++) {
    sampled.push(yield* Queue.take(sampleQueue));
  }

  return sampled; // First 5 events only
});

// =============================================================================
// Example 7: Real-World Scenario - Latest Values Window
// =============================================================================

/**
 * Demonstrates using a sliding queue to keep the latest N values.
 * Useful for metrics, rolling averages, etc.
 */
export const latestValuesWindow = Effect.gen(function* () {
  // Keep last 5 temperature readings
  const temperatureWindow = yield* Queue.sliding<number>(5);

  // Simulate temperature readings over time
  const readings = [20.1, 20.3, 20.5, 21.0, 21.2, 21.5, 22.0, 22.3];

  for (const reading of readings) {
    yield* Queue.offer(temperatureWindow, reading);
  }

  // Get the latest readings
  const latest: number[] = [];
  const size = yield* Queue.size(temperatureWindow);
  for (let i = 0; i < size; i++) {
    latest.push(yield* Queue.take(temperatureWindow));
  }

  return latest; // [21.0, 21.2, 21.5, 22.0, 22.3] - last 5 readings
});
