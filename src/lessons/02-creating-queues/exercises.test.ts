/**
 * Lesson 02: Creating Different Queue Types - Tests
 *
 * Run these tests with: npm run test:lesson02
 */

import { describe, it, expect } from "vitest";
import { Effect, Queue } from "effect";
import {
  createUnboundedStringQueue,
  createDroppingQueue,
  createSlidingQueue,
  demonstrateDroppingBehavior,
  demonstrateSlidingBehavior,
  createLatestMessagesQueue,
  createTaskQueue,
  createSensorSampleQueue,
  calculateRollingAverage,
} from "./exercises";

describe("Lesson 02: Creating Different Queue Types", () => {
  describe("Exercise 1: Create an Unbounded Queue", () => {
    it("should create an unbounded queue", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createUnboundedStringQueue();
        // Unbounded queues can hold many items without blocking
        for (let i = 0; i < 100; i++) {
          yield* Queue.offer(queue, `item-${i}`);
        }
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(100);
    });

    it("should hold string values", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createUnboundedStringQueue();
        yield* Queue.offer(queue, "hello");
        return yield* Queue.take(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe("hello");
    });
  });

  describe("Exercise 2: Create a Dropping Queue", () => {
    it("should create a dropping queue with capacity 5", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createDroppingQueue();
        // Add 10 items, only 5 should be kept
        for (let i = 0; i < 10; i++) {
          yield* Queue.offer(queue, i);
        }
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(5);
    });

    it("should drop new items when full", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createDroppingQueue();
        yield* Queue.offer(queue, 1);
        yield* Queue.offer(queue, 2);
        yield* Queue.offer(queue, 3);
        yield* Queue.offer(queue, 4);
        yield* Queue.offer(queue, 5);
        yield* Queue.offer(queue, 6); // Should be dropped
        return yield* Queue.take(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(1); // First item is preserved
    });
  });

  describe("Exercise 3: Create a Sliding Queue", () => {
    it("should create a sliding queue with capacity 3", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createSlidingQueue();
        yield* Queue.offer(queue, "a");
        yield* Queue.offer(queue, "b");
        yield* Queue.offer(queue, "c");
        yield* Queue.offer(queue, "d"); // "a" should be removed
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(3);
    });

    it("should remove old items when full", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createSlidingQueue();
        yield* Queue.offer(queue, "a");
        yield* Queue.offer(queue, "b");
        yield* Queue.offer(queue, "c");
        yield* Queue.offer(queue, "d"); // "a" removed
        return yield* Queue.take(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe("b"); // "a" was removed, "b" is now first
    });
  });

  describe("Exercise 4: Demonstrate Dropping Behavior", () => {
    it("should return [1, 2, 3] when adding 1-5 to capacity-3 dropping queue", async () => {
      const result = await Effect.runPromise(demonstrateDroppingBehavior());
      expect(result).toEqual([1, 2, 3]);
    });
  });

  describe("Exercise 5: Demonstrate Sliding Behavior", () => {
    it("should return [3, 4, 5] when adding 1-5 to capacity-3 sliding queue", async () => {
      const result = await Effect.runPromise(demonstrateSlidingBehavior());
      expect(result).toEqual([3, 4, 5]);
    });
  });

  describe("Exercise 6: Choose the Right Queue Type (Latest Messages)", () => {
    it("should create a sliding queue for latest messages", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createLatestMessagesQueue();
        // Add 15 messages
        for (let i = 1; i <= 15; i++) {
          yield* Queue.offer(queue, `Message ${i}`);
        }
        // Should only have the last 10
        return yield* Queue.take(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe("Message 6"); // Messages 1-5 were slid out
    });

    it("should have capacity of 10", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createLatestMessagesQueue();
        for (let i = 0; i < 20; i++) {
          yield* Queue.offer(queue, `msg-${i}`);
        }
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(10);
    });
  });

  describe("Exercise 7: Choose the Right Queue Type (Task Queue)", () => {
    it("should create a bounded queue for tasks", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createTaskQueue();
        // Fill to capacity
        for (let i = 0; i < 100; i++) {
          yield* Queue.offer(queue, `task-${i}`);
        }
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(100);
    });
  });

  describe("Exercise 8: Choose the Right Queue Type (Sensor Sampling)", () => {
    it("should create a dropping queue for sensor data", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createSensorSampleQueue();
        // Add many readings
        for (let i = 0; i < 200; i++) {
          yield* Queue.offer(queue, i);
        }
        // Should keep first 100
        const first = yield* Queue.take(queue);
        return first;
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(0); // First reading is preserved
    });

    it("should have capacity of 100", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* createSensorSampleQueue();
        for (let i = 0; i < 200; i++) {
          yield* Queue.offer(queue, i);
        }
        return yield* Queue.size(queue);
      });

      const result = await Effect.runPromise(program);
      expect(result).toBe(100);
    });
  });

  describe("Cumulative Exercise: Rolling Average", () => {
    it("should calculate rolling average of last N values", async () => {
      // Window size 3, values [1, 2, 3, 4, 5]
      // After sliding: [3, 4, 5]
      // Average: (3 + 4 + 5) / 3 = 4
      const result = await Effect.runPromise(
        calculateRollingAverage(3, [1, 2, 3, 4, 5])
      );
      expect(result).toBe(4);
    });

    it("should handle window size larger than values", async () => {
      // Window size 10, values [2, 4, 6]
      // All values fit: [2, 4, 6]
      // Average: (2 + 4 + 6) / 3 = 4
      const result = await Effect.runPromise(
        calculateRollingAverage(10, [2, 4, 6])
      );
      expect(result).toBe(4);
    });

    it("should handle single value window", async () => {
      // Window size 1, values [1, 2, 3, 4, 5]
      // After sliding: [5]
      // Average: 5
      const result = await Effect.runPromise(
        calculateRollingAverage(1, [1, 2, 3, 4, 5])
      );
      expect(result).toBe(5);
    });

    it("should handle empty values", async () => {
      const result = await Effect.runPromise(calculateRollingAverage(5, []));
      expect(result).toBe(0);
    });

    it("should calculate correctly with decimal values", async () => {
      // Window size 2, values [1.5, 2.5, 3.5]
      // After sliding: [2.5, 3.5]
      // Average: (2.5 + 3.5) / 2 = 3
      const result = await Effect.runPromise(
        calculateRollingAverage(2, [1.5, 2.5, 3.5])
      );
      expect(result).toBe(3);
    });
  });
});
