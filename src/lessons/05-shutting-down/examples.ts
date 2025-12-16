/**
 * Lesson 05: Shutting Down Queues - Examples
 *
 * Demonstrates shutdown operations, graceful termination,
 * and handling shutdown in concurrent scenarios.
 */

import { Effect, Queue, Fiber, Option, Chunk } from "effect";

/**
 * Example 1: Basic Shutdown
 *
 * Shows how to shut down a queue and check its shutdown status.
 */
export const basicShutdownExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Add some items
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);

  // Check before shutdown
  const beforeShutdown = yield* Queue.isShutdown(queue);
  console.log(`Before shutdown: isShutdown = ${beforeShutdown}`); // false

  // Shut down the queue
  yield* Queue.shutdown(queue);

  // Check after shutdown
  const afterShutdown = yield* Queue.isShutdown(queue);
  console.log(`After shutdown: isShutdown = ${afterShutdown}`); // true

  return { beforeShutdown, afterShutdown };
});

/**
 * Example 2: Shutdown Interrupts Waiting Take
 *
 * Demonstrates that shutdown interrupts fibers waiting on take.
 */
export const shutdownInterruptsWaitingTake = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  const results: string[] = [];

  // Fork a consumer that will wait for items
  const consumerFiber = yield* Effect.fork(
    Effect.gen(function* () {
      results.push("Consumer waiting...");
      const item = yield* Queue.take(queue);
      results.push(`Got item: ${item}`);
      return item;
    })
  );

  // Give the consumer time to start waiting
  yield* Effect.sleep("10 millis");
  results.push("Shutting down queue...");

  // Shutdown interrupts the waiting take
  yield* Queue.shutdown(queue);

  // Join the fiber - it was interrupted
  const exitResult = yield* Fiber.join(consumerFiber).pipe(
    Effect.map((n) => `success: ${n}`),
    Effect.catchAll(() => Effect.succeed("interrupted"))
  );
  results.push(`Consumer result: ${exitResult}`);

  return results;
});

/**
 * Example 3: Await Shutdown Pattern
 *
 * Shows how to wait for a queue to be shut down from another fiber.
 */
export const awaitShutdownExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  const events: string[] = [];

  // Fork a cleanup fiber that waits for shutdown
  const cleanupFiber = yield* Effect.fork(
    Effect.gen(function* () {
      events.push("Cleanup: waiting for shutdown");
      yield* Queue.awaitShutdown(queue);
      events.push("Cleanup: shutdown detected, cleaning up");
      return "cleanup complete";
    })
  );

  // Do some work
  yield* Queue.offer(queue, 1);
  events.push("Added item 1");
  yield* Queue.offer(queue, 2);
  events.push("Added item 2");

  // Shutdown the queue
  events.push("Initiating shutdown");
  yield* Queue.shutdown(queue);

  // Wait for cleanup to finish
  const cleanupResult = yield* Fiber.join(cleanupFiber);
  events.push(`Cleanup result: ${cleanupResult}`);

  return events;
});

/**
 * Example 4: Poll After Shutdown
 *
 * Shows that poll returns None after shutdown, even if items exist.
 */
export const pollAfterShutdown = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Add items
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);

  // Verify items are there
  const sizeBefore = yield* Queue.size(queue);
  console.log(`Size before shutdown: ${sizeBefore}`); // 2

  // Shutdown
  yield* Queue.shutdown(queue);

  // Poll returns None after shutdown
  const pollResult = yield* Queue.poll(queue);
  console.log(`Poll after shutdown: ${Option.isNone(pollResult) ? "None" : pollResult.value}`);

  // Size is still 2 (items aren't removed by shutdown)
  const sizeAfter = yield* Queue.size(queue);
  console.log(`Size after shutdown: ${sizeAfter}`); // 2

  return {
    sizeBefore,
    pollReturnsNone: Option.isNone(pollResult),
    sizeAfter,
  };
});

/**
 * Example 5: Graceful Producer Shutdown
 *
 * Producer that checks shutdown status before each offer.
 */
export const gracefulProducerExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(5);
  const itemsToProcess = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
  let produced = 0;

  // Fork producer that checks shutdown
  const producerFiber = yield* Effect.fork(
    Effect.gen(function* () {
      for (const item of itemsToProcess) {
        if (yield* Queue.isShutdown(queue)) {
          console.log(`Producer stopped at item ${item} due to shutdown`);
          break;
        }
        yield* Queue.offer(queue, item);
        produced++;
        yield* Effect.sleep("5 millis");
      }
      return produced;
    })
  );

  // Let producer run for a bit
  yield* Effect.sleep("25 millis");

  // Shutdown
  yield* Queue.shutdown(queue);

  // Wait for producer to finish
  const totalProduced = yield* Fiber.join(producerFiber);
  console.log(`Total items produced: ${totalProduced}`);

  return totalProduced;
});

/**
 * Example 6: Drain Queue Before Shutdown
 *
 * Pattern for processing remaining items before shutdown completes.
 */
export const drainBeforeShutdown = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  const processed: number[] = [];

  // Add items
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  // Drain remaining items using takeAll before shutdown
  const remaining = yield* Queue.takeAll(queue);
  Chunk.toArray(remaining).forEach((item) => processed.push(item));

  // Now shutdown the empty queue
  yield* Queue.shutdown(queue);

  const isShutdown = yield* Queue.isShutdown(queue);
  const size = yield* Queue.size(queue);

  return {
    processed,
    isShutdown,
    finalSize: size,
  };
});

/**
 * Example 7: Multiple Consumers with Shutdown
 *
 * Shows how shutdown affects multiple waiting consumers.
 */
export const multipleConsumersShutdown = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  const results: string[] = [];

  // Create multiple consumers
  const consumer = (id: number) =>
    Effect.gen(function* () {
      const item = yield* Queue.take(queue);
      return `Consumer ${id} got: ${item}`;
    }).pipe(Effect.catchAll(() => Effect.succeed(`Consumer ${id} interrupted`)));

  // Fork 3 consumers
  const fibers = yield* Effect.all([
    Effect.fork(consumer(1)),
    Effect.fork(consumer(2)),
    Effect.fork(consumer(3)),
  ]);

  // Give consumers time to start waiting
  yield* Effect.sleep("10 millis");

  // Offer only 1 item
  yield* Queue.offer(queue, 42);
  yield* Effect.sleep("5 millis");

  // Shutdown - remaining consumers get interrupted
  yield* Queue.shutdown(queue);

  // Collect results
  for (const fiber of fibers) {
    const result = yield* Fiber.join(fiber);
    results.push(result);
  }

  return results;
});

/**
 * Example 8: Shutdown Idempotence
 *
 * Calling shutdown multiple times is safe (no-op after first call).
 */
export const shutdownIdempotence = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  yield* Queue.offer(queue, 1);

  // Multiple shutdowns are safe
  yield* Queue.shutdown(queue);
  yield* Queue.shutdown(queue);
  yield* Queue.shutdown(queue);

  const isShutdown = yield* Queue.isShutdown(queue);

  return isShutdown; // true (just once)
});

/**
 * Example 9: Coordinated Shutdown with Signal
 *
 * Using a shutdown queue as a signal for coordinated shutdown.
 */
export const coordinatedShutdown = Effect.gen(function* () {
  const workQueue = yield* Queue.bounded<number>(10);
  const events: string[] = [];

  // Worker that processes items until shutdown
  const worker = Effect.gen(function* () {
    while (!(yield* Queue.isShutdown(workQueue))) {
      const maybeItem = yield* Queue.poll(workQueue);
      if (Option.isSome(maybeItem)) {
        events.push(`Processed: ${maybeItem.value}`);
      } else {
        yield* Effect.sleep("5 millis");
      }
    }
    events.push("Worker exiting gracefully");
  });

  // Start worker
  const workerFiber = yield* Effect.fork(worker);

  // Add work items
  yield* Queue.offer(workQueue, 1);
  yield* Queue.offer(workQueue, 2);
  yield* Queue.offer(workQueue, 3);

  // Give time to process
  yield* Effect.sleep("30 millis");

  // Signal shutdown
  events.push("Signaling shutdown");
  yield* Queue.shutdown(workQueue);

  // Wait for worker
  yield* Fiber.join(workerFiber);

  return events;
});

/**
 * Example 10: Offer After Shutdown
 *
 * Shows that offer returns false after shutdown (item not added).
 */
export const offerAfterShutdown = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Offer before shutdown succeeds
  const offerBefore = yield* Queue.offer(queue, 1);
  const sizeBefore = yield* Queue.size(queue);

  // Shutdown
  yield* Queue.shutdown(queue);

  // Offer after shutdown returns false
  const offerAfter = yield* Queue.offer(queue, 2);
  const sizeAfter = yield* Queue.size(queue);

  return {
    offerBefore, // true
    sizeBefore, // 1
    offerAfter, // false
    sizeAfter, // 1 (no change)
  };
});

// Run examples
const main = Effect.gen(function* () {
  console.log("=== Example 1: Basic Shutdown ===");
  yield* basicShutdownExample;

  console.log("\n=== Example 2: Shutdown Interrupts Waiting Take ===");
  const interruptResults = yield* shutdownInterruptsWaitingTake;
  interruptResults.forEach((r) => console.log(r));

  console.log("\n=== Example 3: Await Shutdown ===");
  const awaitResults = yield* awaitShutdownExample;
  awaitResults.forEach((e) => console.log(e));

  console.log("\n=== Example 4: Poll After Shutdown ===");
  yield* pollAfterShutdown;

  console.log("\n=== Example 5: Graceful Producer ===");
  yield* gracefulProducerExample;

  console.log("\n=== Example 6: Drain Before Shutdown ===");
  const drainResult = yield* drainBeforeShutdown;
  console.log(`Processed: [${drainResult.processed.join(", ")}]`);

  console.log("\n=== Example 7: Multiple Consumers ===");
  const multiResults = yield* multipleConsumersShutdown;
  multiResults.forEach((r) => console.log(r));

  console.log("\n=== Example 8: Shutdown Idempotence ===");
  const idempotent = yield* shutdownIdempotence;
  console.log(`Shutdown is idempotent: ${idempotent}`);

  console.log("\n=== Example 9: Coordinated Shutdown ===");
  const coordEvents = yield* coordinatedShutdown;
  coordEvents.forEach((e) => console.log(e));

  console.log("\n=== Example 10: Offer After Shutdown ===");
  const offerResult = yield* offerAfterShutdown;
  console.log(`Offer before: ${offerResult.offerBefore}, after: ${offerResult.offerAfter}`);
});

// Uncomment to run:
// Effect.runPromise(main);
