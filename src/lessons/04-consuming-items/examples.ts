/**
 * Lesson 04: Consuming Items from a Queue - Examples
 *
 * This file demonstrates the various consumption operations.
 */

import { Effect, Queue, Option, Chunk } from "effect";

// =============================================================================
// Example 1: take - Blocking Consumption
// =============================================================================

/**
 * Demonstrates basic take operation.
 */
export const basicTake = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(10);

  yield* Queue.offer(queue, "first");
  yield* Queue.offer(queue, "second");
  yield* Queue.offer(queue, "third");

  // take removes and returns items in FIFO order
  const item1 = yield* Queue.take(queue);
  const item2 = yield* Queue.take(queue);
  const item3 = yield* Queue.take(queue);

  return [item1, item2, item3]; // ["first", "second", "third"]
});

// =============================================================================
// Example 2: poll - Non-Blocking Check
// =============================================================================

/**
 * Demonstrates poll returning Option.
 */
export const pollExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Poll empty queue - returns None
  const emptyPoll = yield* Queue.poll(queue);

  yield* Queue.offer(queue, 42);

  // Poll with item - returns Some(42)
  const withItem = yield* Queue.poll(queue);

  // Poll again (now empty) - returns None
  const afterTake = yield* Queue.poll(queue);

  return {
    emptyPoll: Option.isNone(emptyPoll),
    withItem: Option.isSome(withItem) ? withItem.value : null,
    afterTake: Option.isNone(afterTake),
  };
  // { emptyPoll: true, withItem: 42, afterTake: true }
});

// =============================================================================
// Example 3: takeUpTo - Partial Batch
// =============================================================================

/**
 * Demonstrates takeUpTo returning available items up to limit.
 */
export const takeUpToExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(20);

  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  // Ask for 10, but only 5 available - returns 5
  const batch1 = yield* Queue.takeUpTo(queue, 10);

  yield* Queue.offerAll(queue, [6, 7, 8, 9, 10, 11, 12, 13]);

  // Ask for 3, returns exactly 3
  const batch2 = yield* Queue.takeUpTo(queue, 3);

  return {
    batch1: Chunk.toArray(batch1), // [1, 2, 3, 4, 5]
    batch2: Chunk.toArray(batch2), // [6, 7, 8]
  };
});

// =============================================================================
// Example 4: takeN - Exact Batch
// =============================================================================

/**
 * Demonstrates takeN waiting for exact number of items.
 */
export const takeNExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(20);

  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

  // Take exactly 3
  const batch1 = yield* Queue.takeN(queue, 3);

  // Take exactly 4
  const batch2 = yield* Queue.takeN(queue, 4);

  return {
    batch1: Chunk.toArray(batch1), // [1, 2, 3]
    batch2: Chunk.toArray(batch2), // [4, 5, 6, 7]
    remaining: yield* Queue.size(queue), // 3
  };
});

// =============================================================================
// Example 5: takeAll - Drain Queue
// =============================================================================

/**
 * Demonstrates takeAll draining the queue.
 */
export const takeAllExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(20);

  yield* Queue.offerAll(queue, ["a", "b", "c", "d", "e"]);

  // Take everything
  const allItems = yield* Queue.takeAll(queue);

  // Queue is now empty
  const sizeAfter = yield* Queue.size(queue);

  // takeAll on empty queue returns empty Chunk
  const emptyTakeAll = yield* Queue.takeAll(queue);

  return {
    allItems: Chunk.toArray(allItems), // ["a", "b", "c", "d", "e"]
    sizeAfter, // 0
    emptyTakeAll: Chunk.toArray(emptyTakeAll), // []
  };
});

// =============================================================================
// Example 6: Continuous Consumer
// =============================================================================

/**
 * A consumer that continuously processes items until interrupted.
 */
export const continuousConsumer = <A>(
  queue: Queue.Queue<A>,
  processItem: (item: A) => Effect.Effect<void>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    const item = yield* Queue.take(queue);
    yield* processItem(item);
    yield* continuousConsumer(queue, processItem);
  });

// =============================================================================
// Example 7: Batch Processor
// =============================================================================

/**
 * Processes items in batches of a specified size.
 */
export const batchProcessor = <A>(
  queue: Queue.Queue<A>,
  batchSize: number,
  processBatch: (items: readonly A[]) => Effect.Effect<void>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    const batch = yield* Queue.takeN(queue, batchSize);
    yield* processBatch(Chunk.toArray(batch));
  });

// =============================================================================
// Example 8: Drain and Process All
// =============================================================================

/**
 * Drains a queue and returns processed results.
 */
export const drainAndProcess = <A, B>(
  queue: Queue.Queue<A>,
  transform: (item: A) => B
): Effect.Effect<readonly B[]> =>
  Effect.gen(function* () {
    const items = yield* Queue.takeAll(queue);
    return Chunk.toArray(items).map(transform);
  });

export const drainAndProcessDemo = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  const doubled = yield* drainAndProcess(queue, (n) => n * 2);
  return doubled; // [2, 4, 6, 8, 10]
});

// =============================================================================
// Example 9: Poll Until Empty
// =============================================================================

/**
 * Polls items until queue is empty, collecting them.
 */
export const pollUntilEmpty = <A>(
  queue: Queue.Queue<A>
): Effect.Effect<readonly A[]> =>
  Effect.gen(function* () {
    const results: A[] = [];

    let next = yield* Queue.poll(queue);
    while (Option.isSome(next)) {
      results.push(next.value);
      next = yield* Queue.poll(queue);
    }

    return results;
  });

export const pollUntilEmptyDemo = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(10);
  yield* Queue.offerAll(queue, ["x", "y", "z"]);

  return yield* pollUntilEmpty(queue); // ["x", "y", "z"]
});

// =============================================================================
// Example 10: Consume with Predicate
// =============================================================================

/**
 * Takes items while they satisfy a predicate.
 */
export const takeWhile = <A>(
  queue: Queue.Queue<A>,
  predicate: (item: A) => boolean
): Effect.Effect<readonly A[]> =>
  Effect.gen(function* () {
    const results: A[] = [];

    let next = yield* Queue.poll(queue);
    while (Option.isSome(next) && predicate(next.value)) {
      results.push(next.value);
      next = yield* Queue.poll(queue);
    }

    // If we stopped because predicate failed, put item back
    // Note: There's no "unget" in Effect Queue, so this pattern
    // has limitations. In practice, use takeUpTo with filtering.

    return results;
  });
