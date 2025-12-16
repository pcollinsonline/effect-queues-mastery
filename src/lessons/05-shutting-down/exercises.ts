/**
 * Lesson 05: Shutting Down Queues - Exercises
 *
 * Complete these exercises to practice queue shutdown operations.
 */

import { Effect, Queue, Option, Fiber, Chunk } from "effect";

/**
 * Exercise 1: Basic Shutdown Check
 *
 * Create a bounded queue with capacity 5, check if it's shutdown (should be false),
 * then shutdown the queue and check again (should be true).
 *
 * Return: { before: boolean, after: boolean }
 */
export const checkShutdownStatus = (): Effect.Effect<{ before: boolean; after: boolean }> => {
  // TODO: Implement
  // 1. Create a bounded queue with capacity 5
  // 2. Check isShutdown (should be false)
  // 3. Shutdown the queue
  // 4. Check isShutdown again (should be true)
  // 5. Return { before, after }
  return Effect.succeed({ before: false, after: false }); // Replace this
};

/**
 * Exercise 2: Shutdown Returns False on Offer
 *
 * Create a bounded queue, add an item, shutdown the queue,
 * then try to add another item. Return the result of the second offer.
 *
 * Return: boolean (should be false after shutdown)
 */
export const offerAfterShutdownReturnsFalse = (): Effect.Effect<boolean> => {
  // TODO: Implement
  // 1. Create a bounded queue with capacity 10
  // 2. Offer a number (should succeed)
  // 3. Shutdown the queue
  // 4. Offer another number
  // 5. Return the result of the second offer
  return Effect.succeed(true); // Replace this
};

/**
 * Exercise 3: Poll Returns None After Shutdown
 *
 * Create a queue, add items, shutdown, then poll.
 * Return whether poll returns None after shutdown.
 *
 * Return: boolean (true if poll returns None)
 */
export const pollReturnsNoneAfterShutdown = (): Effect.Effect<boolean> => {
  // TODO: Implement
  // 1. Create a bounded queue
  // 2. Offer some items
  // 3. Shutdown the queue
  // 4. Poll the queue
  // 5. Return Option.isNone(pollResult)
  return Effect.succeed(false); // Replace this
};

/**
 * Exercise 4: Size After Shutdown
 *
 * Add 3 items to a queue, shutdown, then check the size.
 * Items should still be there after shutdown.
 *
 * Return: number (should be 3)
 */
export const sizeAfterShutdown = (): Effect.Effect<number> => {
  // TODO: Implement
  // 1. Create a bounded queue with capacity 10
  // 2. Offer 3 items
  // 3. Shutdown the queue
  // 4. Return the size
  return Effect.succeed(0); // Replace this
};

/**
 * Exercise 5: Await Shutdown
 *
 * Create a queue, fork a fiber that awaits shutdown,
 * shutdown the queue, and join the fiber.
 *
 * Return: string "shutdown detected"
 */
export const awaitShutdownSignal = (): Effect.Effect<string> => {
  // TODO: Implement
  // 1. Create a bounded queue
  // 2. Fork a fiber that:
  //    - Calls Queue.awaitShutdown
  //    - Returns "shutdown detected"
  // 3. Shutdown the queue
  // 4. Join the fiber and return its result
  return Effect.succeed("not implemented"); // Replace this
};

/**
 * Exercise 6: Shutdown is Idempotent
 *
 * Create a queue, shutdown multiple times, verify it's still shutdown.
 *
 * Return: { shutdowns: number, isShutdown: boolean }
 */
export const shutdownIdempotent = (): Effect.Effect<{ shutdowns: number; isShutdown: boolean }> => {
  // TODO: Implement
  // 1. Create a bounded queue
  // 2. Shutdown 3 times
  // 3. Check isShutdown
  // 4. Return { shutdowns: 3, isShutdown: true }
  return Effect.succeed({ shutdowns: 0, isShutdown: false }); // Replace this
};

/**
 * Exercise 7: Drain Before Shutdown
 *
 * Add items 1-5 to a queue, drain all items using takeAll,
 * then shutdown. Return the drained items and final size.
 *
 * Return: { items: number[], finalSize: number }
 */
export const drainAndShutdown = (): Effect.Effect<{ items: number[]; finalSize: number }> => {
  // TODO: Implement
  // 1. Create a bounded queue with capacity 10
  // 2. Offer items 1, 2, 3, 4, 5
  // 3. Use takeAll to drain all items
  // 4. Shutdown the queue
  // 5. Return { items: [...drained items], finalSize: 0 }
  return Effect.succeed({ items: [], finalSize: 0 }); // Replace this
};

// ============================================================================
// Cumulative Exercises
// ============================================================================

/**
 * Cumulative Exercise 1: Graceful Producer
 *
 * Create a producer that checks isShutdown before each offer.
 * The producer should:
 * - Take an array of items to produce
 * - Check isShutdown before each offer
 * - Stop producing when shutdown is detected
 * - Return the count of items successfully produced
 *
 * Test will create queue, start producer, shutdown after delay,
 * and verify producer stopped gracefully.
 */
export const createGracefulProducer = <ItemType>(
  queue: Queue.Queue<ItemType>,
  items: readonly ItemType[]
): Effect.Effect<number> => {
  // TODO: Implement
  // 1. Loop through items
  // 2. Check isShutdown before each offer
  // 3. If shutdown, break
  // 4. Otherwise, offer the item
  // 5. Add small delay between items (5 millis)
  // 6. Return count of produced items
  return Effect.succeed(0); // Replace this
};

/**
 * Cumulative Exercise 2: Consumer with Graceful Exit
 *
 * Create a consumer that:
 * - Uses poll (non-blocking) to get items
 * - Processes items with provided function
 * - Checks isShutdown to know when to exit
 * - Returns count of items processed
 */
export const createGracefulConsumer = <ItemType>(
  queue: Queue.Queue<ItemType>,
  processItem: (item: ItemType) => Effect.Effect<void>
): Effect.Effect<number> => {
  // TODO: Implement
  // 1. Loop while not shutdown
  // 2. Poll for item
  // 3. If Some, process it and increment counter
  // 4. If None, sleep briefly (5 millis) then continue
  // 5. When shutdown detected, exit and return count
  return Effect.succeed(0); // Replace this
};

/**
 * Cumulative Exercise 3: Coordinated Producer-Consumer Shutdown
 *
 * Create a system where:
 * - Producer adds numbers 1-10 with delays
 * - Consumer processes items
 * - After producing 5 items, shutdown is triggered
 * - Both producer and consumer exit gracefully
 * - Return total produced and consumed counts
 *
 * Use a bounded queue with capacity 3 to create back-pressure.
 */
export const coordinatedShutdown = (): Effect.Effect<{
  produced: number;
  consumed: number;
}> => {
  // TODO: Implement
  // 1. Create bounded queue with capacity 3
  // 2. Fork producer that:
  //    - Produces numbers 1-10
  //    - Checks isShutdown before each offer
  //    - Has 10ms delay between offers
  // 3. Fork consumer that:
  //    - Polls and processes items
  //    - Exits on shutdown
  // 4. Wait 60ms then shutdown the queue
  // 5. Join both fibers
  // 6. Return { produced, consumed }
  return Effect.succeed({ produced: 0, consumed: 0 }); // Replace this
};

/**
 * Cumulative Exercise 4: Shutdown with Multiple Waiters
 *
 * Create a queue with multiple fibers waiting on awaitShutdown.
 * When shutdown is called, all waiters should be notified.
 *
 * Return: number of waiters that received the shutdown signal
 */
export const multipleShutdownWaiters = (waiterCount: number): Effect.Effect<number> => {
  // TODO: Implement
  // 1. Create a bounded queue
  // 2. Fork waiterCount fibers, each calling awaitShutdown then returning 1
  // 3. Shutdown the queue
  // 4. Join all fibers and sum their results
  // 5. Return the sum (should equal waiterCount)
  return Effect.succeed(0); // Replace this
};
