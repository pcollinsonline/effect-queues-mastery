/**
 * Lesson 03: Adding Items to a Queue - Solutions
 *
 * Reference solutions for the exercises.
 */

import { Effect, Queue, Fiber } from "effect";

// =============================================================================
// Exercise 1: Offer Multiple Items
// =============================================================================

export const offerFiveNumbers = (
  queue: Queue.Queue<number>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    yield* Queue.offer(queue, 10);
    yield* Queue.offer(queue, 20);
    yield* Queue.offer(queue, 30);
    yield* Queue.offer(queue, 40);
    yield* Queue.offer(queue, 50);
  });

// =============================================================================
// Exercise 2: Batch Offer
// =============================================================================

export const batchOfferItems = <A>(
  queue: Queue.Queue<A>,
  items: readonly A[]
): Effect.Effect<void> =>
  Effect.gen(function* () {
    yield* Queue.offerAll(queue, items);
  });

// =============================================================================
// Exercise 3: Count Successful Offers
// =============================================================================

export const countSuccessfulOffers = (
  queue: Queue.Queue<number>,
  count: number
): Effect.Effect<number> =>
  Effect.gen(function* () {
    let successCount = 0;
    for (let i = 1; i <= count; i++) {
      const success = yield* Queue.offer(queue, i);
      if (success) {
        successCount++;
      }
    }
    return successCount;
  });

// =============================================================================
// Exercise 4: Offer with Fork
// =============================================================================

export const offerWithFork = (
  queue: Queue.Queue<number>
): Effect.Effect<number> =>
  Effect.gen(function* () {
    // Fork the offer operation
    const fiber = yield* Effect.fork(Queue.offer(queue, 42));

    // Take an item to make room
    const takenItem = yield* Queue.take(queue);

    // Wait for the forked offer to complete
    yield* Fiber.join(fiber);

    return takenItem;
  });

// =============================================================================
// Exercise 5: Create and Fill Queue
// =============================================================================

export const createAndFillQueue = (
  capacity: number
): Effect.Effect<Queue.Queue<number>> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<number>(capacity);

    const numbers: number[] = [];
    for (let i = 1; i <= capacity; i++) {
      numbers.push(i);
    }

    yield* Queue.offerAll(queue, numbers);
    return queue;
  });

// =============================================================================
// Exercise 6: Offer From Generator
// =============================================================================

export const offerRange = (
  queue: Queue.Queue<number>,
  start: number,
  end: number
): Effect.Effect<void> =>
  Effect.gen(function* () {
    const numbers: number[] = [];
    for (let i = start; i <= end; i++) {
      numbers.push(i);
    }
    yield* Queue.offerAll(queue, numbers);
  });

// =============================================================================
// Exercise 7: Conditional Batch Offer
// =============================================================================

export const conditionalBatchOffer = <A>(
  queue: Queue.Queue<A>,
  items: readonly A[],
  threshold: number
): Effect.Effect<boolean> =>
  Effect.gen(function* () {
    const currentSize = yield* Queue.size(queue);
    if (currentSize < threshold) {
      yield* Queue.offerAll(queue, items);
      return true;
    }
    return false;
  });

// =============================================================================
// Cumulative Exercise: Build a Message Queue Producer
// =============================================================================

interface Message {
  readonly id: number;
  readonly content: string;
  readonly priority: "low" | "medium" | "high";
}

export const createMessageProducer = (
  messageData: readonly (readonly [string, "low" | "medium" | "high"])[]
): Effect.Effect<{ queue: Queue.Queue<Message>; messageCount: number }> =>
  Effect.gen(function* () {
    // Create a sliding queue with capacity 50
    const queue = yield* Queue.sliding<Message>(50);

    // Create Message objects from the data
    const messages: Message[] = messageData.map(([content, priority], index) => ({
      id: index,
      content,
      priority,
    }));

    // Offer all messages
    yield* Queue.offerAll(queue, messages);

    // Get the size
    const messageCount = yield* Queue.size(queue);

    return { queue, messageCount };
  });
