/**
 * Lesson 02: Creating Different Queue Types - Solutions
 *
 * Reference solutions for the exercises.
 */

import { Effect, Queue } from "effect";

// =============================================================================
// Exercise 1: Create an Unbounded Queue
// =============================================================================

export const createUnboundedStringQueue = (): Effect.Effect<
  Queue.Queue<string>
> => Queue.unbounded<string>();

// =============================================================================
// Exercise 2: Create a Dropping Queue
// =============================================================================

export const createDroppingQueue = (): Effect.Effect<Queue.Queue<number>> =>
  Queue.dropping<number>(5);

// =============================================================================
// Exercise 3: Create a Sliding Queue
// =============================================================================

export const createSlidingQueue = (): Effect.Effect<Queue.Queue<string>> =>
  Queue.sliding<string>(3);

// =============================================================================
// Exercise 4: Demonstrate Dropping Behavior
// =============================================================================

export const demonstrateDroppingBehavior = (): Effect.Effect<
  readonly number[]
> =>
  Effect.gen(function* () {
    const queue = yield* Queue.dropping<number>(3);

    yield* Queue.offer(queue, 1);
    yield* Queue.offer(queue, 2);
    yield* Queue.offer(queue, 3);
    yield* Queue.offer(queue, 4); // Dropped
    yield* Queue.offer(queue, 5); // Dropped

    const results: number[] = [];
    const size = yield* Queue.size(queue);
    for (let i = 0; i < size; i++) {
      results.push(yield* Queue.take(queue));
    }

    return results; // [1, 2, 3]
  });

// =============================================================================
// Exercise 5: Demonstrate Sliding Behavior
// =============================================================================

export const demonstrateSlidingBehavior = (): Effect.Effect<
  readonly number[]
> =>
  Effect.gen(function* () {
    const queue = yield* Queue.sliding<number>(3);

    yield* Queue.offer(queue, 1);
    yield* Queue.offer(queue, 2);
    yield* Queue.offer(queue, 3);
    yield* Queue.offer(queue, 4); // 1 is removed
    yield* Queue.offer(queue, 5); // 2 is removed

    const results: number[] = [];
    const size = yield* Queue.size(queue);
    for (let i = 0; i < size; i++) {
      results.push(yield* Queue.take(queue));
    }

    return results; // [3, 4, 5]
  });

// =============================================================================
// Exercise 6: Choose the Right Queue Type
// =============================================================================

export const createLatestMessagesQueue = (): Effect.Effect<
  Queue.Queue<string>
> => Queue.sliding<string>(10);

// =============================================================================
// Exercise 7: Choose the Right Queue Type (Part 2)
// =============================================================================

export const createTaskQueue = (): Effect.Effect<Queue.Queue<string>> =>
  Queue.bounded<string>(100);

// =============================================================================
// Exercise 8: Choose the Right Queue Type (Part 3)
// =============================================================================

export const createSensorSampleQueue = (): Effect.Effect<Queue.Queue<number>> =>
  Queue.dropping<number>(100);

// =============================================================================
// Cumulative Exercise: Build a Metrics Buffer
// =============================================================================

export const calculateRollingAverage = (
  windowSize: number,
  values: readonly number[]
): Effect.Effect<number> =>
  Effect.gen(function* () {
    const queue = yield* Queue.sliding<number>(windowSize);

    // Add all values to the queue
    for (const value of values) {
      yield* Queue.offer(queue, value);
    }

    // Collect remaining items
    const items: number[] = [];
    const size = yield* Queue.size(queue);
    for (let i = 0; i < size; i++) {
      items.push(yield* Queue.take(queue));
    }

    // Calculate average
    if (items.length === 0) return 0;
    const sum = items.reduce((acc, val) => acc + val, 0);
    return sum / items.length;
  });
