/**
 * Lesson 01: Introduction to Effect Queues - Solutions
 *
 * Reference solutions for the exercises.
 * Try to complete the exercises yourself before looking here!
 */

import { Effect, Queue } from "effect";

// =============================================================================
// Exercise 1: Create a Bounded Queue
// =============================================================================

export const createNumberQueue = (): Effect.Effect<Queue.Queue<number>> =>
  Queue.bounded<number>(10);

// =============================================================================
// Exercise 2: Add Items to a Queue
// =============================================================================

export const addThreeNumbers = (
  queue: Queue.Queue<number>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    yield* Queue.offer(queue, 1);
    yield* Queue.offer(queue, 2);
    yield* Queue.offer(queue, 3);
  });

// =============================================================================
// Exercise 3: Take Items from a Queue
// =============================================================================

export const takeTwoItems = (
  queue: Queue.Queue<number>
): Effect.Effect<readonly [number, number]> =>
  Effect.gen(function* () {
    const first = yield* Queue.take(queue);
    const second = yield* Queue.take(queue);
    return [first, second] as const;
  });

// =============================================================================
// Exercise 4: Get Queue Size
// =============================================================================

export const getQueueSize = (
  queue: Queue.Queue<number>
): Effect.Effect<number> => Queue.size(queue);

// =============================================================================
// Exercise 5: Create and Populate a Queue
// =============================================================================

export const createAndPopulateQueue = (): Effect.Effect<Queue.Queue<number>> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(5);
    yield* Queue.offer(queue, 10);
    yield* Queue.offer(queue, 20);
    yield* Queue.offer(queue, 30);
    return queue;
  });

// =============================================================================
// Exercise 6: Process Queue Items
// =============================================================================

export const processAndSum = (
  queue: Queue.Queue<number>
): Effect.Effect<number> =>
  Effect.gen(function* () {
    const first = yield* Queue.take(queue);
    const second = yield* Queue.take(queue);
    const third = yield* Queue.take(queue);
    return first * 2 + second * 2 + third * 2;
  });

// =============================================================================
// Exercise 7: String Queue Operations
// =============================================================================

export const addMessagesAndCount = (
  messages: readonly string[]
): Effect.Effect<number> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<string>(10);
    for (const message of messages) {
      yield* Queue.offer(queue, message);
    }
    return yield* Queue.size(queue);
  });

// =============================================================================
// Exercise 8: Queue Round Trip
// =============================================================================

export const roundTripValue = (value: number): Effect.Effect<boolean> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(1);
    yield* Queue.offer(queue, value);
    const retrieved = yield* Queue.take(queue);
    return retrieved === value;
  });
