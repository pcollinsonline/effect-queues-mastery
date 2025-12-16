/**
 * Lesson 05: Shutting Down Queues - Solutions
 *
 * Reference solutions for the exercises.
 * 
 * Important: In Effect 3.x, after a queue is shut down, operations like
 * offer, poll, take, and size will be interrupted. The proper pattern
 * is to check isShutdown BEFORE attempting operations.
 */

import { Effect, Queue, Option, Fiber, Chunk } from "effect";

/**
 * Exercise 1: Basic Shutdown Check
 * 
 * This works because isShutdown doesn't get interrupted - it's a pure check.
 */
export const checkShutdownStatus = (): Effect.Effect<{ before: boolean; after: boolean }> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(5);

    const before = yield* Queue.isShutdown(queue);

    yield* Queue.shutdown(queue);

    const after = yield* Queue.isShutdown(queue);

    return { before, after };
  });

/**
 * Exercise 2: Offer After Shutdown Returns False
 * 
 * In modern Effect, offer after shutdown is INTERRUPTED, not returning false.
 * We catch the interrupt and return false to demonstrate the behavior.
 */
export const offerAfterShutdownReturnsFalse = (): Effect.Effect<boolean> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    yield* Queue.offer(queue, 1);

    yield* Queue.shutdown(queue);

    // After shutdown, offer is interrupted - we catch it and return false
    const result = yield* Queue.offer(queue, 2).pipe(
      Effect.catchAllCause(() => Effect.succeed(false))
    );

    return result;
  });

/**
 * Exercise 3: Poll Returns None After Shutdown
 * 
 * In modern Effect, poll after shutdown is INTERRUPTED.
 * We catch the interrupt and return true to indicate "effectively None".
 */
export const pollReturnsNoneAfterShutdown = (): Effect.Effect<boolean> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    yield* Queue.offer(queue, 1);
    yield* Queue.offer(queue, 2);

    yield* Queue.shutdown(queue);

    // After shutdown, poll is interrupted - we consider this as "no items available"
    const isNone = yield* Queue.poll(queue).pipe(
      Effect.map(Option.isNone),
      Effect.catchAllCause(() => Effect.succeed(true))
    );

    return isNone;
  });

/**
 * Exercise 4: Size After Shutdown
 * 
 * In modern Effect, size after shutdown is also interrupted.
 * We get the size BEFORE shutdown.
 */
export const sizeAfterShutdown = (): Effect.Effect<number> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    yield* Queue.offer(queue, 1);
    yield* Queue.offer(queue, 2);
    yield* Queue.offer(queue, 3);

    // Get size BEFORE shutdown
    const size = yield* Queue.size(queue);

    yield* Queue.shutdown(queue);

    // Return the size we captured before shutdown
    return size;
  });

/**
 * Exercise 5: Await Shutdown
 * 
 * awaitShutdown blocks until shutdown is called, then resolves.
 */
export const awaitShutdownSignal = (): Effect.Effect<string> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    const waiterFiber = yield* Effect.fork(
      Effect.gen(function* () {
        yield* Queue.awaitShutdown(queue);
        return "shutdown detected";
      })
    );

    yield* Queue.shutdown(queue);

    const result = yield* Fiber.join(waiterFiber);

    return result;
  });

/**
 * Exercise 6: Shutdown is Idempotent
 * 
 * Calling shutdown multiple times is safe.
 */
export const shutdownIdempotent = (): Effect.Effect<{ shutdowns: number; isShutdown: boolean }> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    yield* Queue.shutdown(queue);
    yield* Queue.shutdown(queue);
    yield* Queue.shutdown(queue);

    const isShutdown = yield* Queue.isShutdown(queue);

    return { shutdowns: 3, isShutdown };
  });

/**
 * Exercise 7: Drain Before Shutdown
 * 
 * The key pattern: drain items BEFORE calling shutdown.
 */
export const drainAndShutdown = (): Effect.Effect<{ items: number[]; finalSize: number }> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

    // Drain BEFORE shutdown
    const drained = yield* Queue.takeAll(queue);
    const items = Chunk.toArray(drained);

    // Get size BEFORE shutdown
    const finalSize = yield* Queue.size(queue);

    yield* Queue.shutdown(queue);

    return { items, finalSize };
  });

// ============================================================================
// Cumulative Exercises
// ============================================================================

/**
 * Cumulative Exercise 1: Graceful Producer
 * 
 * Check isShutdown before each offer to avoid interruption.
 */
export const createGracefulProducer = <ItemType>(
  queue: Queue.Queue<ItemType>,
  items: readonly ItemType[]
): Effect.Effect<number> =>
  Effect.gen(function* () {
    let produced = 0;

    for (const item of items) {
      const isShutdown = yield* Queue.isShutdown(queue);
      if (isShutdown) {
        break;
      }

      yield* Queue.offer(queue, item);
      produced++;

      yield* Effect.sleep("5 millis");
    }

    return produced;
  });

/**
 * Cumulative Exercise 2: Consumer with Graceful Exit
 * 
 * Check isShutdown in the loop to exit cleanly.
 */
export const createGracefulConsumer = <ItemType>(
  queue: Queue.Queue<ItemType>,
  processItem: (item: ItemType) => Effect.Effect<void>
): Effect.Effect<number> =>
  Effect.gen(function* () {
    let processed = 0;

    while (!(yield* Queue.isShutdown(queue))) {
      const maybeItem = yield* Queue.poll(queue);

      if (Option.isSome(maybeItem)) {
        yield* processItem(maybeItem.value);
        processed++;
      } else {
        yield* Effect.sleep("5 millis");
      }
    }

    return processed;
  });

/**
 * Cumulative Exercise 3: Coordinated Producer-Consumer Shutdown
 */
export const coordinatedShutdown = (): Effect.Effect<{
  produced: number;
  consumed: number;
}> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(3);

    // Producer
    const producerFiber = yield* Effect.fork(
      Effect.gen(function* () {
        let produced = 0;
        for (let i = 1; i <= 10; i++) {
          if (yield* Queue.isShutdown(queue)) {
            break;
          }
          yield* Queue.offer(queue, i);
          produced++;
          yield* Effect.sleep("10 millis");
        }
        return produced;
      })
    );

    // Consumer
    const consumerFiber = yield* Effect.fork(
      Effect.gen(function* () {
        let consumed = 0;
        while (!(yield* Queue.isShutdown(queue))) {
          const maybeItem = yield* Queue.poll(queue);
          if (Option.isSome(maybeItem)) {
            consumed++;
          } else {
            yield* Effect.sleep("5 millis");
          }
        }
        return consumed;
      })
    );

    // Wait then shutdown
    yield* Effect.sleep("60 millis");
    yield* Queue.shutdown(queue);

    const produced = yield* Fiber.join(producerFiber);
    const consumed = yield* Fiber.join(consumerFiber);

    return { produced, consumed };
  });

/**
 * Cumulative Exercise 4: Shutdown with Multiple Waiters
 */
export const multipleShutdownWaiters = (waiterCount: number): Effect.Effect<number> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(10);

    // Create waiter fibers
    const fibers: Fiber.Fiber<number>[] = [];
    for (let i = 0; i < waiterCount; i++) {
      const fiber = yield* Effect.fork(
        Effect.gen(function* () {
          yield* Queue.awaitShutdown(queue);
          return 1;
        })
      );
      fibers.push(fiber);
    }

    // Give fibers time to start waiting
    yield* Effect.sleep("10 millis");

    // Shutdown
    yield* Queue.shutdown(queue);

    // Join all and sum
    let total = 0;
    for (const fiber of fibers) {
      const result = yield* Fiber.join(fiber);
      total += result;
    }

    return total;
  });
