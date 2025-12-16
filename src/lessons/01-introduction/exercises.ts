/**
 * Lesson 01: Introduction to Effect Queues - Exercises
 *
 * Complete the exercises below to practice the basic queue operations.
 * Run the tests with: npm run test:lesson01
 */

import { Effect, Queue } from "effect";

// =============================================================================
// Exercise 1: Create a Bounded Queue
// =============================================================================

/**
 * Create a bounded queue that can hold up to 10 numbers.
 *
 * @returns An Effect that produces a Queue<number> with capacity 10
 */
export const createNumberQueue = (): Effect.Effect<Queue.Queue<number>> => {
  // TODO: Implement this function
  // Hint: Use Queue.bounded<number>(capacity)
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 2: Add Items to a Queue
// =============================================================================

/**
 * Add the numbers 1, 2, and 3 to the given queue (in that order).
 *
 * @param queue - The queue to add items to
 * @returns An Effect that completes after all items are added
 */
export const addThreeNumbers = (
  queue: Queue.Queue<number>
): Effect.Effect<void> => {
  // TODO: Implement this function
  // Hint: Use Queue.offer(queue, value) for each number
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 3: Take Items from a Queue
// =============================================================================

/**
 * Take two items from the queue and return them as a tuple.
 *
 * @param queue - The queue to take items from
 * @returns An Effect that produces a tuple of the first two items
 */
export const takeTwoItems = (
  queue: Queue.Queue<number>
): Effect.Effect<readonly [number, number]> => {
  // TODO: Implement this function
  // Hint: Use Queue.take(queue) twice and combine the results
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 4: Get Queue Size
// =============================================================================

/**
 * Return the current size of the queue.
 *
 * @param queue - The queue to check
 * @returns An Effect that produces the queue size
 */
export const getQueueSize = (
  queue: Queue.Queue<number>
): Effect.Effect<number> => {
  // TODO: Implement this function
  // Hint: Use Queue.size(queue)
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 5: Create and Populate a Queue
// =============================================================================

/**
 * Create a bounded queue with capacity 5 and add the numbers 10, 20, 30 to it.
 * Return the populated queue.
 *
 * @returns An Effect that produces a queue containing [10, 20, 30]
 */
export const createAndPopulateQueue = (): Effect.Effect<Queue.Queue<number>> => {
  // TODO: Implement this function
  // Hint: Create the queue, then use Queue.offer to add each number
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 6: Process Queue Items
// =============================================================================

/**
 * Take all items from the queue (you know there are exactly 3 items),
 * double each value, and return the sum.
 *
 * For example: if queue contains [1, 2, 3], return (1*2) + (2*2) + (3*2) = 12
 *
 * @param queue - The queue containing exactly 3 numbers
 * @returns An Effect that produces the sum of doubled values
 */
export const processAndSum = (
  queue: Queue.Queue<number>
): Effect.Effect<number> => {
  // TODO: Implement this function
  // Hint: Take each item, double it, and accumulate the sum
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 7: String Queue Operations
// =============================================================================

/**
 * Create a bounded string queue with capacity 10, add the given messages,
 * and return how many items are in the queue.
 *
 * @param messages - Array of messages to add
 * @returns An Effect that produces the final queue size
 */
export const addMessagesAndCount = (
  messages: readonly string[]
): Effect.Effect<number> => {
  // TODO: Implement this function
  // Hint: Create queue, iterate over messages with Queue.offer, return size
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 8: Queue Round Trip
// =============================================================================

/**
 * Create a queue, add a value, take it back, and verify it matches.
 * Return true if the value round-trips correctly, false otherwise.
 *
 * @param value - The value to test
 * @returns An Effect that produces true if the round-trip succeeds
 */
export const roundTripValue = (value: number): Effect.Effect<boolean> => {
  // TODO: Implement this function
  // Hint: Create queue, offer the value, take it back, compare
  throw new Error("Not implemented");
};
