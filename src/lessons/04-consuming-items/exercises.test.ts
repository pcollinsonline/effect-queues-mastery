/**
 * Lesson 04: Consuming Items from a Queue - Tests
 *
 * Run these tests with: npm run test:lesson04
 */

import { describe, it, expect } from "vitest";
import { Effect, Queue } from "effect";
import {
  takeThreeItems,
  pollOrDefault,
  takeUpToN,
  takeExactlyN,
  drainQueue,
  countByPolling,
  sumQueueNumbers,
  takeBatches,
  processMessageQueue,
} from "./solutions";

describe("Lesson 04: Consuming Items from a Queue", () => {
  describe("Exercise 1: Take Three Items", () => {
    it("should take three items in order", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<string>(10);
        yield* Queue.offerAll(queue, ["a", "b", "c", "d"]);
        return yield* takeThreeItems(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual(["a", "b", "c"]);
    });

    it("should leave remaining items in queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
        yield* takeThreeItems(queue);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(2);
    });
  });

  describe("Exercise 2: Poll and Extract", () => {
    it("should return value when queue has items", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offer(queue, 42);
        return yield* pollOrDefault(queue, -1);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(42);
    });

    it("should return default when queue is empty", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        return yield* pollOrDefault(queue, -1);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(-1);
    });
  });

  describe("Exercise 3: Take Up To N", () => {
    it("should take up to n items", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
        return yield* takeUpToN(queue, 3);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([1, 2, 3]);
    });

    it("should return fewer items if queue has less", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2]);
        return yield* takeUpToN(queue, 5);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([1, 2]);
    });

    it("should return empty array for empty queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        return yield* takeUpToN(queue, 5);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([]);
    });
  });

  describe("Exercise 4: Take Exactly N", () => {
    it("should take exactly n items", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
        return yield* takeExactlyN(queue, 3);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([1, 2, 3]);
      expect(result.length).toBe(3);
    });
  });

  describe("Exercise 5: Drain Queue", () => {
    it("should take all items", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<string>(10);
        yield* Queue.offerAll(queue, ["x", "y", "z"]);
        return yield* drainQueue(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual(["x", "y", "z"]);
    });

    it("should leave queue empty", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2, 3]);
        yield* drainQueue(queue);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(0);
    });

    it("should return empty array for empty queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        return yield* drainQueue(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([]);
    });
  });

  describe("Exercise 6: Count Items", () => {
    it("should count items by polling", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
        return yield* countByPolling(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(5);
    });

    it("should return 0 for empty queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        return yield* countByPolling(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(0);
    });
  });

  describe("Exercise 7: Sum Queue Numbers", () => {
    it("should sum all numbers", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);
        return yield* sumQueueNumbers(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(15);
    });

    it("should return 0 for empty queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        return yield* sumQueueNumbers(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(0);
    });
  });

  describe("Exercise 8: Take Batches", () => {
    it("should take complete batches", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(20);
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5, 6, 7]);
        return yield* takeBatches(queue, 3);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([
        [1, 2, 3],
        [4, 5, 6],
      ]);
    });

    it("should return empty array if no complete batch possible", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);
        yield* Queue.offerAll(queue, [1, 2]);
        return yield* takeBatches(queue, 5);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual([]);
    });
  });

  describe("Cumulative Exercise: Process Message Queue", () => {
    it("should process all messages and count by type", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<{
          id: number;
          type: "info" | "warning" | "error";
          text: string;
        }>(20);

        yield* Queue.offerAll(queue, [
          { id: 1, type: "info", text: "Info 1" },
          { id: 2, type: "warning", text: "Warning 1" },
          { id: 3, type: "error", text: "Error 1" },
          { id: 4, type: "info", text: "Info 2" },
          { id: 5, type: "error", text: "Error 2" },
        ]);

        return yield* processMessageQueue(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual({
        totalProcessed: 5,
        errorCount: 2,
        warningCount: 1,
        infoCount: 2,
      });
    });

    it("should handle empty queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<{
          id: number;
          type: "info" | "warning" | "error";
          text: string;
        }>(10);
        return yield* processMessageQueue(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toEqual({
        totalProcessed: 0,
        errorCount: 0,
        warningCount: 0,
        infoCount: 0,
      });
    });

    it("should drain the queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<{
          id: number;
          type: "info" | "warning" | "error";
          text: string;
        }>(10);

        yield* Queue.offerAll(queue, [
          { id: 1, type: "info", text: "Test" },
        ]);

        yield* processMessageQueue(queue);
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(0);
    });
  });
});
