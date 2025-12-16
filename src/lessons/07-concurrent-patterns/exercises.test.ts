/**
 * Lesson 07 Tests: Concurrent Patterns with Queues and Fibers
 */

import { describe, it, expect } from "vitest";
import { Effect } from "effect";
import * as Solutions from "./solutions";
import type { Task } from "./exercises";

describe("Lesson 07: Concurrent Patterns with Queues and Fibers", () => {
  describe("Exercise 1: concurrentProducerConsumer", () => {
    it("should produce and consume numbers concurrently", async () => {
      const result = await Effect.runPromise(
        Solutions.concurrentProducerConsumer(5)
      );

      expect(result).toEqual([1, 2, 3, 4, 5]);
    });

    it("should handle larger counts", async () => {
      const result = await Effect.runPromise(
        Solutions.concurrentProducerConsumer(10)
      );

      expect(result).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    });

    it("should handle zero items", async () => {
      const result = await Effect.runPromise(
        Solutions.concurrentProducerConsumer(0)
      );

      expect(result).toEqual([]);
    });
  });

  describe("Exercise 2: simpleWorkerPool", () => {
    it("should process tasks with multiple workers", async () => {
      const result = await Effect.runPromise(
        Solutions.simpleWorkerPool([1, 2, 3, 4, 5], 2)
      );

      // Results may be in any order due to concurrency
      expect(result.sort((a, b) => a - b)).toEqual([2, 4, 6, 8, 10]);
    });

    it("should work with single worker", async () => {
      const result = await Effect.runPromise(
        Solutions.simpleWorkerPool([1, 2, 3], 1)
      );

      expect(result.sort((a, b) => a - b)).toEqual([2, 4, 6]);
    });

    it("should handle empty task list", async () => {
      const result = await Effect.runPromise(
        Solutions.simpleWorkerPool([], 3)
      );

      expect(result).toEqual([]);
    });
  });

  describe("Exercise 3: fanOutDistribution", () => {
    it("should distribute items round-robin", async () => {
      const result = await Effect.runPromise(
        Solutions.fanOutDistribution([1, 2, 3, 4, 5, 6], 3)
      );

      expect(result).toEqual([[1, 4], [2, 5], [3, 6]]);
    });

    it("should handle uneven distribution", async () => {
      const result = await Effect.runPromise(
        Solutions.fanOutDistribution([1, 2, 3, 4, 5], 3)
      );

      expect(result).toEqual([[1, 4], [2, 5], [3]]);
    });

    it("should handle single queue", async () => {
      const result = await Effect.runPromise(
        Solutions.fanOutDistribution([1, 2, 3], 1)
      );

      expect(result).toEqual([[1, 2, 3]]);
    });
  });

  describe("Exercise 4: fanInAggregation", () => {
    it("should aggregate items from multiple producers", async () => {
      const result = await Effect.runPromise(
        Solutions.fanInAggregation([["a", "b"], ["c", "d"], ["e", "f"]])
      );

      // Check all items present (order may vary)
      expect(result.sort()).toEqual(["a", "b", "c", "d", "e", "f"]);
    });

    it("should handle empty arrays", async () => {
      const result = await Effect.runPromise(
        Solutions.fanInAggregation([[], ["a", "b"], []])
      );

      expect(result.sort()).toEqual(["a", "b"]);
    });

    it("should handle single producer", async () => {
      const result = await Effect.runPromise(
        Solutions.fanInAggregation([["x", "y", "z"]])
      );

      expect(result).toEqual(["x", "y", "z"]);
    });
  });

  describe("Exercise 5: twoStagePipeline", () => {
    it("should process through two stages", async () => {
      const result = await Effect.runPromise(
        Solutions.twoStagePipeline([1, 2, 3])
      );

      // Stage 1: *2, Stage 2: +10
      // 1 -> 2 -> 12
      // 2 -> 4 -> 14
      // 3 -> 6 -> 16
      expect(result).toEqual([12, 14, 16]);
    });

    it("should preserve order", async () => {
      const result = await Effect.runPromise(
        Solutions.twoStagePipeline([5, 10, 15])
      );

      // 5 -> 10 -> 20
      // 10 -> 20 -> 30
      // 15 -> 30 -> 40
      expect(result).toEqual([20, 30, 40]);
    });

    it("should handle single item", async () => {
      const result = await Effect.runPromise(Solutions.twoStagePipeline([7]));

      expect(result).toEqual([24]); // 7 * 2 + 10 = 24
    });
  });

  describe("Exercise 6: gracefulProcessor", () => {
    it("should process items and shutdown gracefully", async () => {
      const result = await Effect.runPromise(
        Solutions.gracefulProcessor([1, 2, 3, 4, 5])
      );

      // Each item tripled
      expect(result.sort((a, b) => a - b)).toEqual([3, 6, 9, 12, 15]);
    });

    it("should handle empty input", async () => {
      const result = await Effect.runPromise(Solutions.gracefulProcessor([]));

      expect(result).toEqual([]);
    });
  });

  describe("Exercise 7: parallelBatchConsumer", () => {
    it("should collect items in batches", async () => {
      const result = await Effect.runPromise(
        Solutions.parallelBatchConsumer([1, 2, 3, 4, 5, 6, 7, 8, 9], 2, 3)
      );

      // All items should be collected across all batches
      const allItems = result.flat().sort((a, b) => a - b);
      expect(allItems).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9]);

      // Each batch should have at most batchSize items
      result.forEach((batch) => {
        expect(batch.length).toBeLessThanOrEqual(3);
      });
    });

    it("should handle single consumer", async () => {
      const result = await Effect.runPromise(
        Solutions.parallelBatchConsumer([1, 2, 3, 4, 5], 1, 2)
      );

      const allItems = result.flat().sort((a, b) => a - b);
      expect(allItems).toEqual([1, 2, 3, 4, 5]);
    });
  });

  describe("Exercise 8: errorResilientWorker", () => {
    it("should handle errors and continue processing", async () => {
      const result = await Effect.runPromise(
        Solutions.errorResilientWorker([1, 2, 3, 4, 5, 6])
      );

      // Items divisible by 3 should error
      const sorted = result.sort();
      expect(sorted).toContain("ok:1");
      expect(sorted).toContain("ok:2");
      expect(sorted).toContain("error:3");
      expect(sorted).toContain("ok:4");
      expect(sorted).toContain("ok:5");
      expect(sorted).toContain("error:6");
    });

    it("should process items that don't error", async () => {
      const result = await Effect.runPromise(
        Solutions.errorResilientWorker([1, 2, 4, 5])
      );

      const sorted = result.sort();
      expect(sorted).toEqual(["ok:1", "ok:2", "ok:4", "ok:5"]);
    });
  });

  describe("Cumulative Exercise: taskProcessingSystem", () => {
    it("should process tasks through worker pool", async () => {
      const tasks: Task[] = [
        { id: 1, value: 2 },
        { id: 2, value: 3 },
        { id: 3, value: 4 },
      ];

      const result = await Effect.runPromise(
        Solutions.taskProcessingSystem(tasks, 2)
      );

      // Results may be in any order
      const sortedResults = result.sort((a, b) => a.taskId - b.taskId);

      expect(sortedResults).toEqual([
        { taskId: 1, result: 4 }, // 2^2
        { taskId: 2, result: 9 }, // 3^2
        { taskId: 3, result: 16 }, // 4^2
      ]);
    });

    it("should handle larger task set", async () => {
      const tasks: Task[] = Array.from({ length: 10 }, (_, i) => ({
        id: i + 1,
        value: i + 1,
      }));

      const result = await Effect.runPromise(
        Solutions.taskProcessingSystem(tasks, 3)
      );

      expect(result).toHaveLength(10);

      // Verify all tasks were processed correctly
      const sortedResults = result.sort((a, b) => a.taskId - b.taskId);
      sortedResults.forEach((r, i) => {
        expect(r.taskId).toBe(i + 1);
        expect(r.result).toBe((i + 1) * (i + 1));
      });
    });

    it("should work with single worker", async () => {
      const tasks: Task[] = [
        { id: 1, value: 5 },
        { id: 2, value: 7 },
      ];

      const result = await Effect.runPromise(
        Solutions.taskProcessingSystem(tasks, 1)
      );

      const sortedResults = result.sort((a, b) => a.taskId - b.taskId);
      expect(sortedResults).toEqual([
        { taskId: 1, result: 25 },
        { taskId: 2, result: 49 },
      ]);
    });
  });
});
