/**
 * Lesson 04: Consuming Items from a Queue - Solutions
 *
 * Reference solutions for the exercises.
 */

import { Effect, Queue, Option, Chunk } from "effect";

// =============================================================================
// Exercise 1: Take Three Items
// =============================================================================

export const takeThreeItems = <A>(
  queue: Queue.Queue<A>
): Effect.Effect<readonly [A, A, A]> =>
  Effect.gen(function* () {
    const first = yield* Queue.take(queue);
    const second = yield* Queue.take(queue);
    const third = yield* Queue.take(queue);
    return [first, second, third] as const;
  });

// =============================================================================
// Exercise 2: Poll and Extract
// =============================================================================

export const pollOrDefault = <A>(
  queue: Queue.Queue<A>,
  defaultValue: A
): Effect.Effect<A> =>
  Effect.gen(function* () {
    const result = yield* Queue.poll(queue);
    return Option.getOrElse(result, () => defaultValue);
  });

// =============================================================================
// Exercise 3: Take Up To N
// =============================================================================

export const takeUpToN = <A>(
  queue: Queue.Queue<A>,
  n: number
): Effect.Effect<readonly A[]> =>
  Effect.gen(function* () {
    const chunk = yield* Queue.takeUpTo(queue, n);
    return Chunk.toArray(chunk);
  });

// =============================================================================
// Exercise 4: Take Exactly N
// =============================================================================

export const takeExactlyN = <A>(
  queue: Queue.Queue<A>,
  n: number
): Effect.Effect<readonly A[]> =>
  Effect.gen(function* () {
    const chunk = yield* Queue.takeN(queue, n);
    return Chunk.toArray(chunk);
  });

// =============================================================================
// Exercise 5: Drain Queue
// =============================================================================

export const drainQueue = <A>(
  queue: Queue.Queue<A>
): Effect.Effect<readonly A[]> =>
  Effect.gen(function* () {
    const chunk = yield* Queue.takeAll(queue);
    return Chunk.toArray(chunk);
  });

// =============================================================================
// Exercise 6: Count Items
// =============================================================================

export const countByPolling = <A>(
  queue: Queue.Queue<A>
): Effect.Effect<number> =>
  Effect.gen(function* () {
    let count = 0;
    let result = yield* Queue.poll(queue);

    while (Option.isSome(result)) {
      count++;
      result = yield* Queue.poll(queue);
    }

    return count;
  });

// =============================================================================
// Exercise 7: Sum Queue Numbers
// =============================================================================

export const sumQueueNumbers = (
  queue: Queue.Queue<number>
): Effect.Effect<number> =>
  Effect.gen(function* () {
    const items = yield* Queue.takeAll(queue);
    return Chunk.toArray(items).reduce((sum, n) => sum + n, 0);
  });

// =============================================================================
// Exercise 8: Take Batches
// =============================================================================

export const takeBatches = <A>(
  queue: Queue.Queue<A>,
  batchSize: number
): Effect.Effect<readonly (readonly A[])[]> =>
  Effect.gen(function* () {
    const batches: (readonly A[])[] = [];

    while (true) {
      const batch = yield* Queue.takeUpTo(queue, batchSize);
      const batchArray = Chunk.toArray(batch);

      if (batchArray.length < batchSize) {
        // Put back the partial batch (we can't, so we just stop)
        // In practice, you'd process this partial batch too or handle differently
        break;
      }

      batches.push(batchArray);
    }

    return batches;
  });

// =============================================================================
// Cumulative Exercise: Process Message Queue
// =============================================================================

interface Message {
  readonly id: number;
  readonly type: "info" | "warning" | "error";
  readonly text: string;
}

interface ProcessingResult {
  readonly totalProcessed: number;
  readonly errorCount: number;
  readonly warningCount: number;
  readonly infoCount: number;
}

export const processMessageQueue = (
  queue: Queue.Queue<Message>
): Effect.Effect<ProcessingResult> =>
  Effect.gen(function* () {
    const messages = yield* Queue.takeAll(queue);
    const messageArray = Chunk.toArray(messages);

    let errorCount = 0;
    let warningCount = 0;
    let infoCount = 0;

    for (const message of messageArray) {
      switch (message.type) {
        case "error":
          errorCount++;
          break;
        case "warning":
          warningCount++;
          break;
        case "info":
          infoCount++;
          break;
      }
    }

    return {
      totalProcessed: messageArray.length,
      errorCount,
      warningCount,
      infoCount,
    };
  });
