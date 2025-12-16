/**
 * Lesson 07 Examples: Concurrent Patterns with Queues and Fibers
 *
 * These examples demonstrate how to use Effect Queues with fibers
 * for concurrent processing patterns.
 */

import { Effect, Queue, Fiber, Chunk, Duration } from "effect";

// =============================================================================
// Example 1: Basic Concurrent Producer-Consumer
// =============================================================================
/**
 * Demonstrates forking a producer and consumer to run concurrently.
 */
export const basicConcurrentExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Fork producer to run in background
  const producerFiber = yield* Effect.fork(
    Effect.gen(function* () {
      for (let i = 1; i <= 5; i++) {
        yield* Queue.offer(queue, i);
        yield* Effect.log(`Produced: ${i}`);
      }
    })
  );

  // Fork consumer to run in background
  const consumerFiber = yield* Effect.fork(
    Effect.gen(function* () {
      const results: number[] = [];
      for (let i = 0; i < 5; i++) {
        const item = yield* Queue.take(queue);
        yield* Effect.log(`Consumed: ${item}`);
        results.push(item);
      }
      return results;
    })
  );

  // Wait for both to complete
  yield* Fiber.join(producerFiber);
  const results = yield* Fiber.join(consumerFiber);

  return results; // [1, 2, 3, 4, 5]
});

// =============================================================================
// Example 2: Worker Pool Pattern
// =============================================================================
/**
 * Multiple workers consuming from a single queue concurrently.
 */
interface Task {
  readonly id: number;
  readonly data: string;
}

export const workerPoolExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<Task>(100);
  const results: string[] = [];

  // Create worker function
  const worker = (workerId: number): Effect.Effect<void> =>
    Effect.gen(function* () {
      while (true) {
        const isShutdown = yield* Queue.isShutdown(queue);
        if (isShutdown) break;

        // Use poll to check for items without blocking forever
        const maybeTask = yield* Queue.poll(queue);
        if (maybeTask._tag === "Some") {
          const task = maybeTask.value;
          yield* Effect.log(`Worker ${workerId} processing task ${task.id}`);
          results.push(`Worker ${workerId}: ${task.data}`);
        } else {
          // No items available, check if we should continue
          yield* Effect.sleep("10 millis");
        }
      }
    });

  // Start 3 workers
  const workerFibers = yield* Effect.all([
    Effect.fork(worker(1)),
    Effect.fork(worker(2)),
    Effect.fork(worker(3)),
  ]);

  // Add tasks to queue
  for (let i = 1; i <= 10; i++) {
    yield* Queue.offer(queue, { id: i, data: `Task ${i}` });
  }

  // Give workers time to process
  yield* Effect.sleep("100 millis");

  // Shutdown queue
  yield* Queue.shutdown(queue);

  // Wait for workers to finish
  yield* Effect.all(workerFibers.map(Fiber.join));

  return results;
});

// =============================================================================
// Example 3: Fan-Out Pattern
// =============================================================================
/**
 * Distribute items across multiple queues using round-robin.
 */
export const fanOutExample = Effect.gen(function* () {
  // Create 3 output queues
  const queues = yield* Effect.all([
    Queue.bounded<number>(10),
    Queue.bounded<number>(10),
    Queue.bounded<number>(10),
  ]);

  // Fan out items to queues
  const items = [1, 2, 3, 4, 5, 6, 7, 8, 9];
  for (let i = 0; i < items.length; i++) {
    const targetQueue = queues[i % queues.length];
    yield* Queue.offer(targetQueue, items[i]);
  }

  // Collect results from each queue
  const results = yield* Effect.all(
    queues.map((q) =>
      Effect.gen(function* () {
        const items = yield* Queue.takeAll(q);
        return Chunk.toArray(items);
      })
    )
  );

  return results;
  // Queue 0: [1, 4, 7]
  // Queue 1: [2, 5, 8]
  // Queue 2: [3, 6, 9]
});

// =============================================================================
// Example 4: Fan-In Pattern
// =============================================================================
/**
 * Multiple producers feeding into a single queue.
 */
export const fanInExample = Effect.gen(function* () {
  const outputQueue = yield* Queue.bounded<string>(100);

  // Create multiple producer functions
  const producer = (name: string, count: number): Effect.Effect<void> =>
    Effect.gen(function* () {
      for (let i = 1; i <= count; i++) {
        yield* Queue.offer(outputQueue, `${name}-${i}`);
      }
    });

  // Fork all producers to run concurrently
  const producerFibers = yield* Effect.all([
    Effect.fork(producer("A", 3)),
    Effect.fork(producer("B", 3)),
    Effect.fork(producer("C", 3)),
  ]);

  // Wait for all producers to complete
  yield* Effect.all(producerFibers.map(Fiber.join));

  // Collect all results
  const results = yield* Queue.takeAll(outputQueue);
  return Chunk.toArray(results);
  // Result: mix of A-1, A-2, A-3, B-1, B-2, B-3, C-1, C-2, C-3
});

// =============================================================================
// Example 5: Pipeline with Concurrent Stages
// =============================================================================
/**
 * Multi-stage pipeline with concurrent processing at each stage.
 */
export const pipelineExample = Effect.gen(function* () {
  // Create queues for each stage
  const stage1Queue = yield* Queue.bounded<number>(10);
  const stage2Queue = yield* Queue.bounded<number>(10);
  const outputQueue = yield* Queue.bounded<number>(10);

  // Stage 1: Double the numbers
  const stage1Worker = Effect.fork(
    Effect.gen(function* () {
      for (let i = 0; i < 5; i++) {
        const n = yield* Queue.take(stage1Queue);
        yield* Queue.offer(stage2Queue, n * 2);
      }
    })
  );

  // Stage 2: Add 10
  const stage2Worker = Effect.fork(
    Effect.gen(function* () {
      for (let i = 0; i < 5; i++) {
        const n = yield* Queue.take(stage2Queue);
        yield* Queue.offer(outputQueue, n + 10);
      }
    })
  );

  // Start workers
  const fiber1 = yield* stage1Worker;
  const fiber2 = yield* stage2Worker;

  // Feed input
  yield* Queue.offerAll(stage1Queue, [1, 2, 3, 4, 5]);

  // Wait for pipeline to complete
  yield* Fiber.join(fiber1);
  yield* Fiber.join(fiber2);

  // Collect results
  const results = yield* Queue.takeAll(outputQueue);
  return Chunk.toArray(results);
  // Input: [1, 2, 3, 4, 5]
  // After stage 1: [2, 4, 6, 8, 10]
  // After stage 2: [12, 14, 16, 18, 20]
});

// =============================================================================
// Example 6: Graceful Shutdown
// =============================================================================
/**
 * Demonstrates coordinated shutdown of workers.
 */
export const gracefulShutdownExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(100);
  const processed: number[] = [];

  // Worker that handles shutdown gracefully
  const worker = Effect.gen(function* () {
    while (true) {
      const isShutdown = yield* Queue.isShutdown(queue);
      if (isShutdown) {
        yield* Effect.log("Worker: Queue shutdown, exiting");
        break;
      }

      const maybeItem = yield* Queue.poll(queue);
      if (maybeItem._tag === "Some") {
        processed.push(maybeItem.value);
        yield* Effect.log(`Processed: ${maybeItem.value}`);
      } else {
        yield* Effect.sleep("10 millis");
      }
    }
  });

  // Start worker
  const workerFiber = yield* Effect.fork(worker);

  // Add some items
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  // Give time to process
  yield* Effect.sleep("50 millis");

  // Initiate graceful shutdown
  yield* Queue.shutdown(queue);

  // Wait for worker to finish
  yield* Fiber.join(workerFiber);

  return processed;
});

// =============================================================================
// Example 7: Bounded Concurrency with Effect.forEach
// =============================================================================
/**
 * Using Effect.forEach with concurrency option for controlled parallelism.
 */
export const boundedConcurrencyExample = Effect.gen(function* () {
  const results: string[] = [];

  const processItem = (item: number): Effect.Effect<string> =>
    Effect.gen(function* () {
      yield* Effect.log(`Processing ${item}`);
      yield* Effect.sleep("10 millis");
      return `Result-${item}`;
    });

  const items = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];

  // Process with max 3 concurrent operations
  const processedResults = yield* Effect.forEach(items, processItem, {
    concurrency: 3,
  });

  return processedResults;
});

// =============================================================================
// Example 8: Producer-Consumer with Backpressure
// =============================================================================
/**
 * Demonstrates how bounded queues create natural backpressure.
 */
export const backpressureExample = Effect.gen(function* () {
  // Small capacity queue - producer will wait when full
  const queue = yield* Queue.bounded<number>(3);
  const timeline: string[] = [];

  // Fast producer
  const producer = Effect.fork(
    Effect.gen(function* () {
      for (let i = 1; i <= 6; i++) {
        timeline.push(`Offering ${i}`);
        yield* Queue.offer(queue, i);
        timeline.push(`Offered ${i}`);
      }
    })
  );

  // Slow consumer
  const consumer = Effect.fork(
    Effect.gen(function* () {
      for (let i = 0; i < 6; i++) {
        yield* Effect.sleep("20 millis");
        const item = yield* Queue.take(queue);
        timeline.push(`Consumed ${item}`);
      }
    })
  );

  const producerFiber = yield* producer;
  const consumerFiber = yield* consumer;

  yield* Fiber.join(producerFiber);
  yield* Fiber.join(consumerFiber);

  return timeline;
  // Shows producer waiting when queue is full
});

// =============================================================================
// Example 9: Multiple Consumers with takeUpTo
// =============================================================================
/**
 * Batch processing with multiple consumers using takeUpTo.
 */
export const batchConsumersExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(100);
  const batches: number[][] = [];

  // Consumer that takes batches
  const batchConsumer = (id: string): Effect.Effect<void> =>
    Effect.gen(function* () {
      while (true) {
        const isShutdown = yield* Queue.isShutdown(queue);
        if (isShutdown) break;

        const batch = yield* Queue.takeUpTo(queue, 3);
        const items = Chunk.toArray(batch);

        if (items.length > 0) {
          batches.push(items);
          yield* Effect.log(`Consumer ${id} got batch: ${items.join(", ")}`);
        } else {
          yield* Effect.sleep("10 millis");
        }
      }
    });

  // Start consumers
  const consumerFibers = yield* Effect.all([
    Effect.fork(batchConsumer("A")),
    Effect.fork(batchConsumer("B")),
  ]);

  // Add items
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

  // Give time to process
  yield* Effect.sleep("100 millis");

  // Shutdown
  yield* Queue.shutdown(queue);
  yield* Effect.all(consumerFibers.map(Fiber.join));

  return batches;
});

// =============================================================================
// Example 10: Error Handling in Concurrent Workers
// =============================================================================
/**
 * Workers that continue processing even after errors.
 */
export const errorHandlingExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  const results: string[] = [];

  const processItem = (item: number): Effect.Effect<string, Error> => {
    if (item === 3) {
      return Effect.fail(new Error(`Failed on ${item}`));
    }
    return Effect.succeed(`Processed ${item}`);
  };

  // Resilient worker that catches and logs errors
  const resilientWorker = Effect.gen(function* () {
    while (true) {
      const isShutdown = yield* Queue.isShutdown(queue);
      if (isShutdown) break;

      const maybeItem = yield* Queue.poll(queue);
      if (maybeItem._tag === "Some") {
        const item = maybeItem.value;

        // Catch errors and continue
        const result = yield* Effect.catchAll(processItem(item), (error) =>
          Effect.succeed(`Error: ${error.message}`)
        );

        results.push(result);
      } else {
        yield* Effect.sleep("10 millis");
      }
    }
  });

  // Start worker
  const workerFiber = yield* Effect.fork(resilientWorker);

  // Add items including one that will fail
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  // Give time to process
  yield* Effect.sleep("100 millis");

  // Shutdown
  yield* Queue.shutdown(queue);
  yield* Fiber.join(workerFiber);

  return results;
  // ["Processed 1", "Processed 2", "Error: Failed on 3", "Processed 4", "Processed 5"]
});

// =============================================================================
// Run Examples
// =============================================================================
export const runExamples = Effect.gen(function* () {
  yield* Effect.log("=== Example 1: Basic Concurrent ===");
  const ex1 = yield* basicConcurrentExample;
  yield* Effect.log(`Result: ${ex1.join(", ")}`);

  yield* Effect.log("\n=== Example 3: Fan-Out ===");
  const ex3 = yield* fanOutExample;
  yield* Effect.log(`Results: ${JSON.stringify(ex3)}`);

  yield* Effect.log("\n=== Example 4: Fan-In ===");
  const ex4 = yield* fanInExample;
  yield* Effect.log(`Results: ${ex4.join(", ")}`);

  yield* Effect.log("\n=== Example 5: Pipeline ===");
  const ex5 = yield* pipelineExample;
  yield* Effect.log(`Results: ${ex5.join(", ")}`);

  yield* Effect.log("\n=== Example 7: Bounded Concurrency ===");
  const ex7 = yield* boundedConcurrencyExample;
  yield* Effect.log(`Results: ${ex7.join(", ")}`);
});

// Uncomment to run:
// Effect.runPromise(runExamples).catch(console.error);
