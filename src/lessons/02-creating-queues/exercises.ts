/**
 * Lesson 02: Creating Different Queue Types - Exercises
 *
 * Complete the exercises below to practice creating different queue types.
 * Run the tests with: npm run test:lesson02
 */

import { Effect, Queue } from "effect";

// =============================================================================
// Exercise 1: Create an Unbounded Queue
// =============================================================================

/**
 * Create an unbounded queue that holds strings.
 *
 * @returns An Effect that produces an unbounded Queue<string>
 */
export const createUnboundedStringQueue = (): Effect.Effect<
  Queue.Queue<string>
> => {
  // TODO: Implement this function
  // Hint: Use Queue.unbounded<string>()
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 2: Create a Dropping Queue
// =============================================================================

/**
 * Create a dropping queue with capacity 5 that holds numbers.
 *
 * @returns An Effect that produces a dropping Queue<number> with capacity 5
 */
export const createDroppingQueue = (): Effect.Effect<Queue.Queue<number>> => {
  // TODO: Implement this function
  // Hint: Use Queue.dropping<number>(capacity)
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 3: Create a Sliding Queue
// =============================================================================

/**
 * Create a sliding queue with capacity 3 that holds strings.
 *
 * @returns An Effect that produces a sliding Queue<string> with capacity 3
 */
export const createSlidingQueue = (): Effect.Effect<Queue.Queue<string>> => {
  // TODO: Implement this function
  // Hint: Use Queue.sliding<string>(capacity)
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 4: Demonstrate Dropping Behavior
// =============================================================================

/**
 * Create a dropping queue with capacity 3, add numbers 1-5, and return all
 * items in the queue. This demonstrates that new items are dropped when full.
 *
 * @returns An Effect that produces an array of the items in the queue
 */
export const demonstrateDroppingBehavior = (): Effect.Effect<
  readonly number[]
> => {
  // TODO: Implement this function
  // 1. Create a dropping queue with capacity 3
  // 2. Offer numbers 1, 2, 3, 4, 5
  // 3. Take all items and return them
  // Expected: [1, 2, 3] (4 and 5 are dropped)
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 5: Demonstrate Sliding Behavior
// =============================================================================

/**
 * Create a sliding queue with capacity 3, add numbers 1-5, and return all
 * items in the queue. This demonstrates that old items are removed when full.
 *
 * @returns An Effect that produces an array of the items in the queue
 */
export const demonstrateSlidingBehavior = (): Effect.Effect<
  readonly number[]
> => {
  // TODO: Implement this function
  // 1. Create a sliding queue with capacity 3
  // 2. Offer numbers 1, 2, 3, 4, 5
  // 3. Take all items and return them
  // Expected: [3, 4, 5] (1 and 2 are slid out)
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 6: Choose the Right Queue Type
// =============================================================================

/**
 * Scenario: You're building a "latest messages" display that shows the
 * 10 most recent chat messages. Older messages should be replaced by
 * newer ones automatically.
 *
 * Create the appropriate queue type for this scenario.
 *
 * @returns An Effect that produces the appropriate queue type
 */
export const createLatestMessagesQueue = (): Effect.Effect<
  Queue.Queue<string>
> => {
  // TODO: Choose and create the right queue type for this scenario
  // Hint: Think about which queue type keeps the most recent items
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 7: Choose the Right Queue Type (Part 2)
// =============================================================================

/**
 * Scenario: You're building a task queue where every task must be processed.
 * If the queue is full, producers should wait until there's space.
 *
 * Create a queue with capacity 100 for this scenario.
 *
 * @returns An Effect that produces the appropriate queue type
 */
export const createTaskQueue = (): Effect.Effect<Queue.Queue<string>> => {
  // TODO: Choose and create the right queue type for this scenario
  // Hint: Which queue type applies back-pressure when full?
  throw new Error("Not implemented");
};

// =============================================================================
// Exercise 8: Choose the Right Queue Type (Part 3)
// =============================================================================

/**
 * Scenario: You're sampling sensor data. You want to collect the first 100
 * readings and ignore any additional readings.
 *
 * Create a queue for this scenario.
 *
 * @returns An Effect that produces the appropriate queue type
 */
export const createSensorSampleQueue = (): Effect.Effect<
  Queue.Queue<number>
> => {
  // TODO: Choose and create the right queue type for this scenario
  // Hint: Which queue type discards new items when full?
  throw new Error("Not implemented");
};

// =============================================================================
// Cumulative Exercise: Build a Metrics Buffer
// =============================================================================

/**
 * Build a metrics buffer using a sliding queue.
 *
 * Requirements:
 * 1. Create a sliding queue with capacity `windowSize`
 * 2. Add all values from the `values` array to the queue
 * 3. Collect all remaining items from the queue
 * 4. Return the average of those items
 *
 * This simulates a rolling average window where we only care about
 * the most recent `windowSize` values.
 *
 * @param windowSize - The number of recent values to keep
 * @param values - All values to process
 * @returns An Effect that produces the average of the windowed values
 */
export const calculateRollingAverage = (
  windowSize: number,
  values: readonly number[]
): Effect.Effect<number> => {
  // TODO: Implement this function
  // 1. Create a sliding queue with capacity windowSize
  // 2. Offer all values
  // 3. Take all items from the queue
  // 4. Calculate and return the average
  throw new Error("Not implemented");
};
