/**
 * Lesson 03: Adding Items to a Queue - Tests
 *
 * Run these tests with: npm run test:lesson03
 */

import { describe, it, expect } from "vitest";
import { Effect, Queue } from "effect";
import {
  offerFiveNumbers,
  batchOfferItems,
  countSuccessfulOffers,
  offerWithFork,
  createAndFillQueue,
  offerRange,
  conditionalBatchOffer,
  createMessageProducer,
} from "./solutions.js";

describe("Lesson 03: Adding Items to a Queue", () => {
  describe("Exercise 1: Offer Multiple Items", () => {
    it("should add numbers 10, 20, 30, 40, 50 to the queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* offerFiveNumbers(queue);

        const items: number[] = [];
        for (let i = 0; i < 5; i++) {
          items.push(yield* Queue.take(queue));
        }
        return items;
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([10, 20, 30, 40, 50]);
    });

    it("should result in queue size of 5", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* offerFiveNumbers(queue);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(5);
    });
  });

  describe("Exercise 2: Batch Offer", () => {
    it("should add all items from array", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<string>(10);
        yield* batchOfferItems(queue, ["a", "b", "c"]);

        const items: string[] = [];
        for (let i = 0; i < 3; i++) {
          items.push(yield* Queue.take(queue));
        }
        return items;
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual(["a", "b", "c"]);
    });

    it("should work with empty array", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* batchOfferItems(queue, []);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(0);
    });
  });

  describe("Exercise 3: Count Successful Offers", () => {
    it("should count successful offers on dropping queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.dropping<number>(5);
        return yield* countSuccessfulOffers(queue, 10);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(5); // Only first 5 succeed
    });

    it("should return count when all succeed", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.dropping<number>(20);
        return yield* countSuccessfulOffers(queue, 10);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(10); // All 10 succeed
    });
  });

  describe("Exercise 4: Offer with Fork", () => {
    it("should fork the offer and take the existing item", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(1);
        yield* Queue.offer(queue, 99); // Pre-fill with 99
        return yield* offerWithFork(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(99);
    });

    it("should leave the new item in the queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(1);
        yield* Queue.offer(queue, 99);
        yield* offerWithFork(queue);
        return yield* Queue.take(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(42);
    });
  });

  describe("Exercise 5: Create and Fill Queue", () => {
    it("should create a queue with numbers 1 through capacity", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createAndFillQueue(5);
        const items: number[] = [];
        for (let i = 0; i < 5; i++) {
          items.push(yield* Queue.take(queue));
        }
        return items;
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([1, 2, 3, 4, 5]);
    });

    it("should have correct size", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createAndFillQueue(10);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(10);
    });
  });

  describe("Exercise 6: Offer From Generator", () => {
    it("should add all numbers in range", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* offerRange(queue, 5, 8);

        const items: number[] = [];
        const size = yield* Queue.size(queue);
        for (let i = 0; i < size; i++) {
          items.push(yield* Queue.take(queue));
        }
        return items;
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([5, 6, 7, 8]);
    });

    it("should handle single number range", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* offerRange(queue, 3, 3);
        return yield* Queue.take(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(3);
    });
  });

  describe("Exercise 7: Conditional Batch Offer", () => {
    it("should offer when below threshold", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offer(queue, 1); // Size is 1
        const offered = yield* conditionalBatchOffer(queue, [2, 3, 4], 5);
        return { offered, size: yield* Queue.size(queue) };
      });

      const result = await Effect.runPromise(program);
      expect(result.offered).toBe(true);
      expect(result.size).toBe(4);
    });

    it("should not offer when at or above threshold", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]); // Size is 5
        const offered = yield* conditionalBatchOffer(queue, [6, 7, 8], 5);
        return { offered, size: yield* Queue.size(queue) };
      });

      const result = await Effect.runPromise(program);
      expect(result.offered).toBe(false);
      expect(result.size).toBe(5);
    });
  });

  describe("Cumulative Exercise: Message Queue Producer", () => {
    it("should create a sliding queue and add messages", async () => {
      const messageData: readonly (readonly [
        string,
        "low" | "medium" | "high"
      ])[] = [
        ["Hello", "high"],
        ["World", "low"],
        ["Test", "medium"],
      ];

      const result = await Effect.runPromise(
        createMessageProducer(messageData)
      );

      expect(result.messageCount).toBe(3);
    });

    it("should preserve only latest 50 messages", async () => {
      // Create 60 messages
      const messageData: (readonly [string, "low" | "medium" | "high"])[] = [];
      for (let i = 0; i < 60; i++) {
        messageData.push([`Message ${i}`, "medium"]);
      }

      const result = await Effect.runPromise(
        createMessageProducer(messageData)
      );

      // Should only have 50 messages (sliding queue)
      expect(result.messageCount).toBe(50);

      // First message should be id 10 (first 10 were slid out)
      const program = Effect.gen(function* () {
        const { queue } = yield* createMessageProducer(messageData);
        const firstMessage = yield* Queue.take(queue);
        return firstMessage;
      });

      const firstMessage = await Effect.runPromise(program);
      expect(firstMessage.id).toBe(10);
    });

    it("should create messages with correct structure", async () => {
      const messageData: readonly (readonly [
        string,
        "low" | "medium" | "high"
      ])[] = [["Test content", "high"]];

      const program = Effect.gen(function* () {
        const { queue } = yield* createMessageProducer(messageData);
        return yield* Queue.take(queue);
      });

      const message = await Effect.runPromise(program);
      expect(message).toEqual({
        id: 0,
        content: "Test content",
        priority: "high",
      });
    });
  });
});
