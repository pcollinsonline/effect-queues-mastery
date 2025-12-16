/**
 * Lesson 06 Tests: Type-Safe Access with Enqueue and Dequeue
 */

import { describe, it, expect } from "vitest";
import { Effect, Queue, Chunk } from "effect";
import * as Solutions from "./solutions";

describe("Lesson 06: Type-Safe Access with Enqueue and Dequeue", () => {
  describe("Exercise 1: numberProducer", () => {
    it("should produce numbers 1 to n", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          const produced = yield* Solutions.numberProducer(queue, 5);
          const items = yield* Queue.takeAll(queue);
          return { produced, items: Chunk.toArray(items) };
        })
      );

      expect(result.produced).toBe(5);
      expect(result.items).toEqual([1, 2, 3, 4, 5]);
    });

    it("should produce zero items when count is 0", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          const produced = yield* Solutions.numberProducer(queue, 0);
          const items = yield* Queue.takeAll(queue);
          return { produced, items: Chunk.toArray(items) };
        })
      );

      expect(result.produced).toBe(0);
      expect(result.items).toEqual([]);
    });
  });

  describe("Exercise 2: numberConsumer", () => {
    it("should consume n items from the queue", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          yield* Queue.offerAll(queue, [10, 20, 30, 40, 50]);
          return yield* Solutions.numberConsumer(queue, 3);
        })
      );

      expect(result).toEqual([10, 20, 30]);
    });

    it("should consume all items when count matches queue size", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          yield* Queue.offerAll(queue, [1, 2, 3]);
          return yield* Solutions.numberConsumer(queue, 3);
        })
      );

      expect(result).toEqual([1, 2, 3]);
    });
  });

  describe("Exercise 3: uppercaseStage", () => {
    it("should transform strings to uppercase", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const input = yield* Queue.bounded<string>(10);
          const output = yield* Queue.bounded<string>(10);

          yield* Queue.offerAll(input, ["hello", "world", "effect"]);
          yield* Solutions.uppercaseStage(input, output, 3);

          const transformed = yield* Queue.takeAll(output);
          return Chunk.toArray(transformed);
        })
      );

      expect(result).toEqual(["HELLO", "WORLD", "EFFECT"]);
    });

    it("should return the count of processed items", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const input = yield* Queue.bounded<string>(10);
          const output = yield* Queue.bounded<string>(10);

          yield* Queue.offerAll(input, ["a", "b"]);
          return yield* Solutions.uppercaseStage(input, output, 2);
        })
      );

      expect(result).toBe(2);
    });
  });

  describe("Exercise 4: sumAllItems", () => {
    it("should sum all items in the queue", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
          return yield* Solutions.sumAllItems(queue);
        })
      );

      expect(result).toBe(15);
    });

    it("should return 0 for empty queue", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          return yield* Solutions.sumAllItems(queue);
        })
      );

      expect(result).toBe(0);
    });
  });

  describe("Exercise 5: batchProducer", () => {
    it("should offer all items at once", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<string>(10);
          const success = yield* Solutions.batchProducer(queue, [
            "a",
            "b",
            "c",
          ]);
          const items = yield* Queue.takeAll(queue);
          return { success, items: Chunk.toArray(items) };
        })
      );

      expect(result.success).toBe(true);
      expect(result.items).toEqual(["a", "b", "c"]);
    });

    it("should handle empty array", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<string>(10);
          const success = yield* Solutions.batchProducer(queue, []);
          const size = yield* Queue.size(queue);
          return { success, size };
        })
      );

      expect(result.success).toBe(true);
      expect(result.size).toBe(0);
    });
  });

  describe("Exercise 6: pollingConsumer", () => {
    it("should poll available items without blocking", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          yield* Queue.offerAll(queue, [1, 2, 3]);
          return yield* Solutions.pollingConsumer(queue, 5);
        })
      );

      expect(result).toEqual([1, 2, 3]);
    });

    it("should return empty array for empty queue", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          return yield* Solutions.pollingConsumer(queue, 5);
        })
      );

      expect(result).toEqual([]);
    });

    it("should stop at maxItems even if more available", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
          return yield* Solutions.pollingConsumer(queue, 3);
        })
      );

      expect(result).toEqual([1, 2, 3]);
    });
  });

  describe("Exercise 7: createProducerConsumerPair", () => {
    it("should create working producer and consumer views", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const pair = yield* Solutions.createProducerConsumerPair<number>(10);

          // Use producer to add items
          yield* Queue.offer(pair.producer, 1);
          yield* Queue.offer(pair.producer, 2);
          yield* Queue.offer(pair.producer, 3);

          // Use consumer to take items
          const items: number[] = [];
          items.push(yield* Queue.take(pair.consumer));
          items.push(yield* Queue.take(pair.consumer));
          items.push(yield* Queue.take(pair.consumer));

          return items;
        })
      );

      expect(result).toEqual([1, 2, 3]);
    });

    it("should share state between producer and consumer", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const pair = yield* Solutions.createProducerConsumerPair<string>(5);

          yield* Queue.offer(pair.producer, "test");
          const producerSize = yield* Queue.size(pair.producer);
          const consumerSize = yield* Queue.size(pair.consumer);

          return { producerSize, consumerSize };
        })
      );

      expect(result.producerSize).toBe(1);
      expect(result.consumerSize).toBe(1);
    });
  });

  describe("Exercise 8: getQueueSize", () => {
    it("should get size from Enqueue", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          yield* Queue.offerAll(queue, [1, 2, 3]);
          const enqueue: Queue.Enqueue<number> = queue;
          return yield* Solutions.getQueueSize(enqueue);
        })
      );

      expect(result).toBe(3);
    });

    it("should get size from Dequeue", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* Queue.bounded<number>(10);
          yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
          const dequeue: Queue.Dequeue<number> = queue;
          return yield* Solutions.getQueueSize(dequeue);
        })
      );

      expect(result).toBe(5);
    });
  });

  describe("Cumulative Exercise: runMessagePipeline", () => {
    it("should process messages through the pipeline", async () => {
      const result = await Effect.runPromise(
        Solutions.runMessagePipeline(3)
      );

      expect(result).toHaveLength(3);
      expect(result[0].content).toBe("MESSAGE 1");
      expect(result[1].content).toBe("MESSAGE 2");
      expect(result[2].content).toBe("MESSAGE 3");
    });

    it("should preserve message ids through pipeline", async () => {
      const result = await Effect.runPromise(
        Solutions.runMessagePipeline(5)
      );

      const ids = result.map((m) => m.id);
      expect(ids).toEqual([1, 2, 3, 4, 5]);
    });

    it("should handle single message", async () => {
      const result = await Effect.runPromise(
        Solutions.runMessagePipeline(1)
      );

      expect(result).toHaveLength(1);
      expect(result[0].content).toBe("MESSAGE 1");
      expect(result[0].id).toBe(1);
    });

    it("should transform content to uppercase", async () => {
      const result = await Effect.runPromise(
        Solutions.runMessagePipeline(2)
      );

      // All content should be uppercase
      result.forEach((msg) => {
        expect(msg.content).toBe(msg.content.toUpperCase());
        expect(msg.content).toMatch(/^MESSAGE \d+$/);
      });
    });
  });
});
