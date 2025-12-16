/**
 * Lesson 03: Adding Items to a Queue - Examples
 *
 * This file demonstrates the offer and offerAll operations.
 */

import { Effect, Queue, Fiber, Array as Arr } from "effect";

// =============================================================================
// Example 1: Basic offer Operation
// =============================================================================

/**
 * Demonstrates basic offer usage with different queue types.
 */
export const basicOffer = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(10);

  // offer returns true when successful
  const result1 = yield* Queue.offer(queue, "hello");
  const result2 = yield* Queue.offer(queue, "world");

  return { result1, result2, size: yield* Queue.size(queue) };
  // { result1: true, result2: true, size: 2 }
});

// =============================================================================
// Example 2: offer with Dropping Queue
// =============================================================================

/**
 * Shows how offer returns false when items are dropped.
 */
export const offerWithDropping = Effect.gen(function* () {
  const queue = yield* Queue.dropping<number>(3);

  const results: boolean[] = [];

  for (let i = 1; i <= 5; i++) {
    const result = yield* Queue.offer(queue, i);
    results.push(result);
  }

  return results; // [true, true, true, false, false]
});

// =============================================================================
// Example 3: offerAll for Batch Adding
// =============================================================================

/**
 * Demonstrates adding multiple items at once with offerAll.
 */
export const batchOffer = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(100);

  // Add an array of items
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  // Add items from a range
  const moreItems = Arr.range(6, 10);
  yield* Queue.offerAll(queue, moreItems);

  return yield* Queue.size(queue); // 10
});

// =============================================================================
// Example 4: Handling Back-Pressure with Fork
// =============================================================================

/**
 * Demonstrates forking offers to handle back-pressure.
 */
export const forkOnFullQueue = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(2);

  // Fill the queue
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);
  // Queue is now full!

  // Fork the next offer - it will wait for space
  const offerFiber = yield* Effect.fork(Queue.offer(queue, 3));

  // The offer is suspended, we can do other work
  const takenValue = yield* Queue.take(queue); // Makes room

  // Now the forked offer can complete
  yield* Fiber.join(offerFiber);

  return {
    taken: takenValue, // 1
    finalSize: yield* Queue.size(queue), // 2
  };
});

// =============================================================================
// Example 5: offerAll with Different Iterables
// =============================================================================

/**
 * Shows offerAll works with various iterable types.
 */
export const offerAllVariants = Effect.gen(function* () {
  const queue = yield* Queue.unbounded<number>();

  // From array
  yield* Queue.offerAll(queue, [1, 2, 3]);

  // From Set
  yield* Queue.offerAll(queue, new Set([4, 5, 6]));

  // From generator function
  function* generateNumbers(start: number, end: number): Generator<number> {
    for (let i = start; i <= end; i++) {
      yield i;
    }
  }
  yield* Queue.offerAll(queue, generateNumbers(7, 10));

  return yield* Queue.size(queue); // 10
});

// =============================================================================
// Example 6: Conditional Offering Pattern
// =============================================================================

/**
 * A pattern for checking capacity before offering.
 * Note: This has race conditions in concurrent scenarios!
 */
export const conditionalOffer = <A>(
  queue: Queue.Queue<A>,
  value: A,
  maxCapacity: number
): Effect.Effect<boolean> =>
  Effect.gen(function* () {
    const currentSize = yield* Queue.size(queue);
    if (currentSize < maxCapacity) {
      return yield* Queue.offer(queue, value);
    }
    return false;
  });

export const conditionalOfferDemo = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(5);

  const results: boolean[] = [];
  for (let i = 0; i < 7; i++) {
    const result = yield* conditionalOffer(queue, i, 5);
    results.push(result);
  }

  return results; // [true, true, true, true, true, false, false]
});

// =============================================================================
// Example 7: Producer Function
// =============================================================================

/**
 * A reusable producer that adds items with logging.
 */
export const createProducer = <A>(
  queue: Queue.Queue<A>,
  items: readonly A[],
  name: string
): Effect.Effect<void> =>
  Effect.gen(function* () {
    for (const item of items) {
      yield* Queue.offer(queue, item);
      yield* Effect.log(`${name} produced: ${String(item)}`);
    }
    yield* Effect.log(`${name} finished producing ${items.length} items`);
  });

export const producerDemo = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  yield* createProducer(queue, [1, 2, 3, 4, 5], "NumberProducer");

  return yield* Queue.size(queue); // 5
});

// =============================================================================
// Example 8: Batched Producer
// =============================================================================

/**
 * A producer that works with batches of items.
 */
export const batchedProducer = <A>(
  queue: Queue.Queue<A>,
  batches: readonly (readonly A[])[]
): Effect.Effect<number> =>
  Effect.gen(function* () {
    let totalOffered = 0;

    for (const batch of batches) {
      yield* Queue.offerAll(queue, batch);
      totalOffered += batch.length;
    }

    return totalOffered;
  });

export const batchedProducerDemo = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(100);

  const batches = [
    [1, 2, 3],
    [4, 5, 6],
    [7, 8, 9, 10],
  ];

  const totalOffered = yield* batchedProducer(queue, batches);

  return {
    totalOffered, // 10
    queueSize: yield* Queue.size(queue), // 10
  };
});
