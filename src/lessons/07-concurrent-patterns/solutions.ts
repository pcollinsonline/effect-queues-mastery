/**
 * Lesson 07 Solutions: Concurrent Patterns with Queues and Fibers
 */

import { Effect, Queue, Fiber, Chunk, Option } from "effect";
import type { Task, TaskResult } from "./exercises";

// =============================================================================
// Exercise 1: Concurrent Producer-Consumer
// =============================================================================
export const concurrentProducerConsumer = (
  n: number
): Effect.Effect<number[]> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    // Fork producer
    const producerFiber = yield* Effect.fork(
      Effect.gen(function* () {
        for (let i = 1; i <= n; i++) {
          yield* Queue.offer(queue, i);
        }
      })
    );

    // Fork consumer
    const consumerFiber = yield* Effect.fork(
      Effect.gen(function* () {
        const results: number[] = [];
        for (let i = 0; i < n; i++) {
          const item = yield* Queue.take(queue);
          results.push(item);
        }
        return results;
      })
    );

    // Wait for both
    yield* Fiber.join(producerFiber);
    const results = yield* Fiber.join(consumerFiber);

    return results;
  });

// =============================================================================
// Exercise 2: Simple Worker Pool
// =============================================================================
export const simpleWorkerPool = (
  tasks: readonly number[],
  workerCount: number
): Effect.Effect<number[]> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(100);
    const results: number[] = [];

    // Worker function
    const worker = Effect.gen(function* () {
      while (true) {
        const isShutdown = yield* Queue.isShutdown(queue);
        if (isShutdown) break;

        const maybeItem = yield* Queue.poll(queue);
        if (Option.isSome(maybeItem)) {
          results.push(maybeItem.value * 2);
        } else {
          yield* Effect.sleep("5 millis");
        }
      }
    });

    // Fork workers
    const workerFibers = yield* Effect.all(
      Array.from({ length: workerCount }, () => Effect.fork(worker))
    );

    // Add tasks
    yield* Queue.offerAll(queue, tasks);

    // Wait for processing
    yield* Effect.sleep("50 millis");

    // Shutdown
    yield* Queue.shutdown(queue);

    // Wait for workers
    yield* Effect.all(workerFibers.map(Fiber.join));

    return results;
  });

// =============================================================================
// Exercise 3: Fan-Out Distribution
// =============================================================================
export const fanOutDistribution = (
  items: readonly number[],
  queueCount: number
): Effect.Effect<number[][]> =>
  Effect.gen(function* () {
    // Create queues
    const queues = yield* Effect.all(
      Array.from({ length: queueCount }, () => Queue.bounded<number>(10))
    );

    // Distribute items round-robin
    for (let i = 0; i < items.length; i++) {
      const targetQueue = queues[i % queueCount];
      yield* Queue.offer(targetQueue, items[i]);
    }

    // Collect results from each queue
    const results = yield* Effect.all(
      queues.map((q) =>
        Effect.gen(function* () {
          const chunk = yield* Queue.takeAll(q);
          return Chunk.toArray(chunk);
        })
      )
    );

    return results;
  });

// =============================================================================
// Exercise 4: Fan-In Aggregation
// =============================================================================
export const fanInAggregation = (
  inputs: readonly (readonly string[])[]
): Effect.Effect<string[]> =>
  Effect.gen(function* () {
    const outputQueue = yield* Queue.bounded<string>(100);

    // Fork a producer for each input array
    const producerFibers = yield* Effect.all(
      inputs.map((inputArray) =>
        Effect.fork(
          Effect.gen(function* () {
            for (const item of inputArray) {
              yield* Queue.offer(outputQueue, item);
            }
          })
        )
      )
    );

    // Wait for all producers
    yield* Effect.all(producerFibers.map(Fiber.join));

    // Collect all results
    const results = yield* Queue.takeAll(outputQueue);
    return Chunk.toArray(results);
  });

// =============================================================================
// Exercise 5: Two-Stage Pipeline
// =============================================================================
export const twoStagePipeline = (
  inputs: readonly number[]
): Effect.Effect<number[]> =>
  Effect.gen(function* () {
    const stage1Queue = yield* Queue.bounded<number>(10);
    const stage2Queue = yield* Queue.bounded<number>(10);
    const outputQueue = yield* Queue.bounded<number>(10);

    const count = inputs.length;

    // Stage 1 worker: multiply by 2
    const stage1Fiber = yield* Effect.fork(
      Effect.gen(function* () {
        for (let i = 0; i < count; i++) {
          const n = yield* Queue.take(stage1Queue);
          yield* Queue.offer(stage2Queue, n * 2);
        }
      })
    );

    // Stage 2 worker: add 10
    const stage2Fiber = yield* Effect.fork(
      Effect.gen(function* () {
        for (let i = 0; i < count; i++) {
          const n = yield* Queue.take(stage2Queue);
          yield* Queue.offer(outputQueue, n + 10);
        }
      })
    );

    // Feed input
    yield* Queue.offerAll(stage1Queue, inputs);

    // Wait for pipeline
    yield* Fiber.join(stage1Fiber);
    yield* Fiber.join(stage2Fiber);

    // Collect results
    const results = yield* Queue.takeAll(outputQueue);
    return Chunk.toArray(results);
  });

// =============================================================================
// Exercise 6: Graceful Shutdown
// =============================================================================
export const gracefulProcessor = (
  items: readonly number[]
): Effect.Effect<number[]> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(20);
    const results: number[] = [];

    // Worker that polls and processes
    const worker = Effect.gen(function* () {
      while (true) {
        const isShutdown = yield* Queue.isShutdown(queue);
        if (isShutdown) break;

        const maybeItem = yield* Queue.poll(queue);
        if (Option.isSome(maybeItem)) {
          results.push(maybeItem.value * 3);
        } else {
          yield* Effect.sleep("5 millis");
        }
      }
    });

    // Fork worker
    const workerFiber = yield* Effect.fork(worker);

    // Add items
    yield* Queue.offerAll(queue, items);

    // Wait for processing
    yield* Effect.sleep("50 millis");

    // Shutdown
    yield* Queue.shutdown(queue);

    // Wait for worker
    yield* Fiber.join(workerFiber);

    return results;
  });

// =============================================================================
// Exercise 7: Parallel Batch Consumer
// =============================================================================
export const parallelBatchConsumer = (
  items: readonly number[],
  consumerCount: number,
  batchSize: number
): Effect.Effect<number[][]> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(100);
    const batches: number[][] = [];

    // Consumer that takes batches
    const consumer = Effect.gen(function* () {
      while (true) {
        const isShutdown = yield* Queue.isShutdown(queue);
        if (isShutdown) break;

        const batch = yield* Queue.takeUpTo(queue, batchSize);
        const batchArray = Chunk.toArray(batch);

        if (batchArray.length > 0) {
          batches.push(batchArray);
        } else {
          yield* Effect.sleep("5 millis");
        }
      }
    });

    // Fork consumers
    const consumerFibers = yield* Effect.all(
      Array.from({ length: consumerCount }, () => Effect.fork(consumer))
    );

    // Add items
    yield* Queue.offerAll(queue, items);

    // Wait for processing
    yield* Effect.sleep("50 millis");

    // Shutdown
    yield* Queue.shutdown(queue);

    // Wait for consumers
    yield* Effect.all(consumerFibers.map(Fiber.join));

    return batches;
  });

// =============================================================================
// Exercise 8: Error-Resilient Worker
// =============================================================================
export const errorResilientWorker = (
  items: readonly number[]
): Effect.Effect<string[]> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(20);
    const results: string[] = [];

    const processItem = (item: number): Effect.Effect<string, Error> => {
      if (item % 3 === 0) {
        return Effect.fail(new Error(`Failed on ${item}`));
      }
      return Effect.succeed(`ok:${item}`);
    };

    // Worker that handles errors
    const worker = Effect.gen(function* () {
      while (true) {
        const isShutdown = yield* Queue.isShutdown(queue);
        if (isShutdown) break;

        const maybeItem = yield* Queue.poll(queue);
        if (Option.isSome(maybeItem)) {
          const item = maybeItem.value;
          const result = yield* Effect.catchAll(processItem(item), () =>
            Effect.succeed(`error:${item}`)
          );
          results.push(result);
        } else {
          yield* Effect.sleep("5 millis");
        }
      }
    });

    // Fork worker
    const workerFiber = yield* Effect.fork(worker);

    // Add items
    yield* Queue.offerAll(queue, items);

    // Wait for processing
    yield* Effect.sleep("50 millis");

    // Shutdown
    yield* Queue.shutdown(queue);

    // Wait for worker
    yield* Fiber.join(workerFiber);

    return results;
  });

// =============================================================================
// Cumulative Exercise: Task Processing System
// =============================================================================
export const taskProcessingSystem = (
  tasks: readonly Task[],
  workerCount: number
): Effect.Effect<TaskResult[]> =>
  Effect.gen(function* () {
    const taskQueue = yield* Queue.bounded<Task>(50);
    const resultQueue = yield* Queue.bounded<TaskResult>(50);

    const taskCount = tasks.length;
    let processedCount = 0;

    // Worker function
    const worker = Effect.gen(function* () {
      while (true) {
        const isShutdown = yield* Queue.isShutdown(taskQueue);
        if (isShutdown) break;

        const maybeTask = yield* Queue.poll(taskQueue);
        if (Option.isSome(maybeTask)) {
          const task = maybeTask.value;
          const result: TaskResult = {
            taskId: task.id,
            result: task.value * task.value,
          };
          yield* Queue.offer(resultQueue, result);
          processedCount++;
        } else {
          yield* Effect.sleep("5 millis");
        }
      }
    });

    // Fork workers
    const workerFibers = yield* Effect.all(
      Array.from({ length: workerCount }, () => Effect.fork(worker))
    );

    // Add tasks
    yield* Queue.offerAll(taskQueue, tasks);

    // Wait until all tasks are processed
    while (processedCount < taskCount) {
      yield* Effect.sleep("10 millis");
    }

    // Shutdown task queue
    yield* Queue.shutdown(taskQueue);

    // Wait for workers
    yield* Effect.all(workerFibers.map(Fiber.join));

    // Collect results
    const results = yield* Queue.takeAll(resultQueue);
    return Chunk.toArray(results);
  });
