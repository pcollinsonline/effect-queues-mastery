/**
 * Lesson 06 Solutions: Type-Safe Access with Enqueue and Dequeue
 */

import { Effect, Queue, Chunk, Option } from "effect";
import type { ProducerConsumerPair, Message } from "./exercises";

// =============================================================================
// Exercise 1: Create a Type-Safe Producer
// =============================================================================
export const numberProducer = (
  output: Queue.Enqueue<number>,
  count: number
): Effect.Effect<number> =>
  Effect.gen(function* () {
    for (let i = 1; i <= count; i++) {
      yield* Queue.offer(output, i);
    }
    return count;
  });

// =============================================================================
// Exercise 2: Create a Type-Safe Consumer
// =============================================================================
export const numberConsumer = (
  input: Queue.Dequeue<number>,
  count: number
): Effect.Effect<number[]> =>
  Effect.gen(function* () {
    const results: number[] = [];
    for (let i = 0; i < count; i++) {
      const n = yield* Queue.take(input);
      results.push(n);
    }
    return results;
  });

// =============================================================================
// Exercise 3: String Transformer Pipeline Stage
// =============================================================================
export const uppercaseStage = (
  input: Queue.Dequeue<string>,
  output: Queue.Enqueue<string>,
  count: number
): Effect.Effect<number> =>
  Effect.gen(function* () {
    for (let i = 0; i < count; i++) {
      const str = yield* Queue.take(input);
      yield* Queue.offer(output, str.toUpperCase());
    }
    return count;
  });

// =============================================================================
// Exercise 4: Sum Consumer
// =============================================================================
export const sumAllItems = (
  input: Queue.Dequeue<number>
): Effect.Effect<number> =>
  Effect.gen(function* () {
    const items = yield* Queue.takeAll(input);
    const array = Chunk.toArray(items);
    return array.reduce((sum, n) => sum + n, 0);
  });

// =============================================================================
// Exercise 5: Batch Producer
// =============================================================================
export const batchProducer = (
  output: Queue.Enqueue<string>,
  items: readonly string[]
): Effect.Effect<boolean> => Queue.offerAll(output, items);

// =============================================================================
// Exercise 6: Polling Consumer
// =============================================================================
export const pollingConsumer = (
  input: Queue.Dequeue<number>,
  maxItems: number
): Effect.Effect<number[]> =>
  Effect.gen(function* () {
    const results: number[] = [];
    for (let i = 0; i < maxItems; i++) {
      const maybeItem = yield* Queue.poll(input);
      if (Option.isNone(maybeItem)) {
        break;
      }
      results.push(maybeItem.value);
    }
    return results;
  });

// =============================================================================
// Exercise 7: Create Producer-Consumer Pair
// =============================================================================
export const createProducerConsumerPair = <A>(
  capacity: number
): Effect.Effect<ProducerConsumerPair<A>> =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<A>(capacity);
    return {
      producer: queue,
      consumer: queue,
    };
  });

// =============================================================================
// Exercise 8: Size Monitor
// =============================================================================
export const getQueueSize = <A>(
  queue: Queue.Enqueue<A> | Queue.Dequeue<A>
): Effect.Effect<number> => Queue.size(queue);

// =============================================================================
// Cumulative Exercise: Message Processing Pipeline
// =============================================================================
export const messageGenerator = (
  output: Queue.Enqueue<Message>,
  count: number
): Effect.Effect<void> =>
  Effect.gen(function* () {
    for (let i = 1; i <= count; i++) {
      yield* Queue.offer(output, {
        id: i,
        content: `Message ${i}`,
        timestamp: Date.now(),
      });
    }
  });

export const messageTransformer = (
  input: Queue.Dequeue<Message>,
  output: Queue.Enqueue<Message>,
  count: number
): Effect.Effect<void> =>
  Effect.gen(function* () {
    for (let i = 0; i < count; i++) {
      const msg = yield* Queue.take(input);
      yield* Queue.offer(output, {
        ...msg,
        content: msg.content.toUpperCase(),
      });
    }
  });

export const messageCollector = (
  input: Queue.Dequeue<Message>,
  count: number
): Effect.Effect<Message[]> =>
  Effect.gen(function* () {
    const messages: Message[] = [];
    for (let i = 0; i < count; i++) {
      messages.push(yield* Queue.take(input));
    }
    return messages;
  });

export const runMessagePipeline = (
  messageCount: number
): Effect.Effect<Message[]> =>
  Effect.gen(function* () {
    // Create the two queues
    const inputQueue = yield* Queue.bounded<Message>(10);
    const outputQueue = yield* Queue.bounded<Message>(10);

    // Generate messages to input queue
    yield* messageGenerator(inputQueue, messageCount);

    // Transform from input to output
    yield* messageTransformer(inputQueue, outputQueue, messageCount);

    // Collect from output
    const messages = yield* messageCollector(outputQueue, messageCount);

    return messages;
  });
