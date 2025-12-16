/**
 * Lesson 01: Introduction to Effect Queues - Examples
 *
 * This file demonstrates the basic concepts of Effect Queues.
 */

import { Effect, Queue } from "effect";

// =============================================================================
// Example 1: Creating a Queue and Basic Operations
// =============================================================================

/**
 * Creates a bounded queue and performs basic offer/take operations.
 * This demonstrates the fundamental queue workflow.
 */
export const basicQueueExample = Effect.gen(function* () {
  // Create a bounded queue with capacity 100
  const queue = yield* Queue.bounded<number>(100);

  // Add items to the queue
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);
  yield* Queue.offer(queue, 3);

  // Take items (FIFO order)
  const first = yield* Queue.take(queue);
  const second = yield* Queue.take(queue);
  const third = yield* Queue.take(queue);

  return { first, second, third }; // { first: 1, second: 2, third: 3 }
});

// =============================================================================
// Example 2: Checking Queue Size
// =============================================================================

/**
 * Demonstrates how to check the current size of a queue.
 */
export const queueSizeExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(10);

  const initialSize = yield* Queue.size(queue);

  yield* Queue.offer(queue, "hello");
  yield* Queue.offer(queue, "world");

  const afterOffers = yield* Queue.size(queue);

  yield* Queue.take(queue);

  const afterTake = yield* Queue.size(queue);

  return {
    initialSize, // 0
    afterOffers, // 2
    afterTake, // 1
  };
});

// =============================================================================
// Example 3: Queue with Different Types
// =============================================================================

/**
 * Queues can hold any type, including complex objects.
 */
interface Task {
  readonly id: number;
  readonly name: string;
  readonly priority: "low" | "medium" | "high";
}

export const typedQueueExample = Effect.gen(function* () {
  const taskQueue = yield* Queue.bounded<Task>(50);

  yield* Queue.offer(taskQueue, {
    id: 1,
    name: "Send email",
    priority: "high",
  });

  yield* Queue.offer(taskQueue, {
    id: 2,
    name: "Generate report",
    priority: "low",
  });

  const nextTask = yield* Queue.take(taskQueue);

  return nextTask; // { id: 1, name: "Send email", priority: "high" }
});

// =============================================================================
// Example 4: Simple Producer Function
// =============================================================================

/**
 * A producer function that adds a sequence of numbers to a queue.
 */
export const produceNumbers = (
  queue: Queue.Queue<number>,
  count: number
): Effect.Effect<void> =>
  Effect.gen(function* () {
    for (let i = 1; i <= count; i++) {
      yield* Queue.offer(queue, i);
    }
  });

// =============================================================================
// Example 5: Simple Consumer Function
// =============================================================================

/**
 * A consumer function that takes and processes items from a queue.
 */
export const consumeOne = (
  queue: Queue.Queue<number>
): Effect.Effect<number> =>
  Effect.gen(function* () {
    const value = yield* Queue.take(queue);
    // In a real scenario, you might process the value here
    return value;
  });

// =============================================================================
// Example 6: Combined Producer/Consumer
// =============================================================================

/**
 * Demonstrates a simple producer/consumer workflow.
 * Note: This is sequential - not truly concurrent (we'll cover that in Lesson 7).
 */
export const producerConsumerExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Produce some items
  yield* produceNumbers(queue, 5);

  // Consume them
  const results: number[] = [];
  for (let i = 0; i < 5; i++) {
    const value = yield* consumeOne(queue);
    results.push(value);
  }

  return results; // [1, 2, 3, 4, 5]
});

// =============================================================================
// Running Examples
// =============================================================================

// You can run any example like this:
// Effect.runPromise(basicQueueExample).then(console.log);
