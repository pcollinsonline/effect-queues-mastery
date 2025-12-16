/**
 * Lesson 01: Introduction to Effect Queues - Tests
 *
 * Run these tests with: npm run test:lesson01
 */

import { describe, it, expect } from "vitest";
import { Effect, Queue } from "effect";
import {
  createNumberQueue,
  addThreeNumbers,
  takeTwoItems,
  getQueueSize,
  createAndPopulateQueue,
  processAndSum,
  addMessagesAndCount,
  roundTripValue,
} from "./exercises";

describe("Lesson 01: Introduction to Effect Queues", () => {
  describe("Exercise 1: Create a Bounded Queue", () => {
    it("should create a queue with capacity 10", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createNumberQueue();
        // Add 10 items - should not block
        for (let i = 0; i < 10; i++) {
          yield* Queue.offer(queue, i);
        }
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(10);
    });

    it("should create a queue that holds numbers", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createNumberQueue();
        yield* Queue.offer(queue, 42);
        return yield* Queue.take(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(42);
    });
  });

  describe("Exercise 2: Add Items to a Queue", () => {
    it("should add numbers 1, 2, 3 to the queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* addThreeNumbers(queue);
        const first = yield* Queue.take(queue);
        const second = yield* Queue.take(queue);
        const third = yield* Queue.take(queue);
        return [first, second, third];
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([1, 2, 3]);
    });

    it("should result in queue size of 3", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* addThreeNumbers(queue);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(3);
    });
  });

  describe("Exercise 3: Take Items from a Queue", () => {
    it("should take the first two items in FIFO order", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offer(queue, 100);
        yield* Queue.offer(queue, 200);
        yield* Queue.offer(queue, 300);
        return yield* takeTwoItems(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([100, 200]);
    });

    it("should leave one item in the queue after taking two", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offer(queue, 1);
        yield* Queue.offer(queue, 2);
        yield* Queue.offer(queue, 3);
        yield* takeTwoItems(queue);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(1);
    });
  });

  describe("Exercise 4: Get Queue Size", () => {
    it("should return 0 for empty queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        return yield* getQueueSize(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(0);
    });

    it("should return correct size after operations", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offer(queue, 1);
        yield* Queue.offer(queue, 2);
        yield* Queue.offer(queue, 3);
        yield* Queue.take(queue);
        return yield* getQueueSize(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(2);
    });
  });

  describe("Exercise 5: Create and Populate a Queue", () => {
    it("should create a queue with items 10, 20, 30", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createAndPopulateQueue();
        const first = yield* Queue.take(queue);
        const second = yield* Queue.take(queue);
        const third = yield* Queue.take(queue);
        return [first, second, third];
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([10, 20, 30]);
    });

    it("should have size 3", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createAndPopulateQueue();
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(3);
    });
  });

  describe("Exercise 6: Process Queue Items", () => {
    it("should return sum of doubled values", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offer(queue, 1);
        yield* Queue.offer(queue, 2);
        yield* Queue.offer(queue, 3);
        return yield* processAndSum(queue);
      });

      // (1*2) + (2*2) + (3*2) = 2 + 4 + 6 = 12
      const result = await Effect.runPromise(program);
      expect(result).toBe(12);
    });

    it("should work with different values", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offer(queue, 5);
        yield* Queue.offer(queue, 10);
        yield* Queue.offer(queue, 15);
        return yield* processAndSum(queue);
      });

      // (5*2) + (10*2) + (15*2) = 10 + 20 + 30 = 60
      const result = await Effect.runPromise(program);
      expect(result).toBe(60);
    });
  });

  describe("Exercise 7: String Queue Operations", () => {
    it("should return count of added messages", async () => {
      const result = await Effect.runPromise(
        addMessagesAndCount(["hello", "world", "effect"])
      );
      expect(result).toBe(3);
    });

    it("should return 0 for empty array", async () => {
      const result = await Effect.runPromise(addMessagesAndCount([]));
      expect(result).toBe(0);
    });

    it("should handle single message", async () => {
      const result = await Effect.runPromise(addMessagesAndCount(["single"]));
      expect(result).toBe(1);
    });
  });

  describe("Exercise 8: Queue Round Trip", () => {
    it("should return true for successful round trip", async () => {
      const result = await Effect.runPromise(roundTripValue(42));
      expect(result).toBe(true);
    });

    it("should work with zero", async () => {
      const result = await Effect.runPromise(roundTripValue(0));
      expect(result).toBe(true);
    });

    it("should work with negative numbers", async () => {
      const result = await Effect.runPromise(roundTripValue(-100));
      expect(result).toBe(true);
    });
  });
});
