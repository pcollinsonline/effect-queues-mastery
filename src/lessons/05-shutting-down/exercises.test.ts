/**
 * Lesson 05: Shutting Down Queues - Tests
 *
 * Run with: npm run test:lesson05
 */

import { describe, it, expect } from "vitest";
import { Effect, Queue, Fiber, Option } from "effect";
import * as Exercises from "./solutions";

describe("Lesson 05: Shutting Down Queues", () => {
  describe("Exercise 1: Basic Shutdown Check", () => {
    it("should return false before shutdown and true after", async () => {
      const result = await Effect.runPromise(Exercises.checkShutdownStatus());

      expect(result.before).toBe(false);
      expect(result.after).toBe(true);
    });
  });

  describe("Exercise 2: Shutdown Returns False on Offer", () => {
    it("should return false when offering after shutdown", async () => {
      const result = await Effect.runPromise(Exercises.offerAfterShutdownReturnsFalse());

      expect(result).toBe(false);
    });
  });

  describe("Exercise 3: Poll Returns None After Shutdown", () => {
    it("should return true (poll returns None after shutdown)", async () => {
      const result = await Effect.runPromise(Exercises.pollReturnsNoneAfterShutdown());

      expect(result).toBe(true);
    });
  });

  describe("Exercise 4: Size After Shutdown", () => {
    it("should still report size after shutdown", async () => {
      const result = await Effect.runPromise(Exercises.sizeAfterShutdown());

      expect(result).toBe(3);
    });
  });

  describe("Exercise 5: Await Shutdown", () => {
    it("should signal shutdown to waiting fiber", async () => {
      const result = await Effect.runPromise(Exercises.awaitShutdownSignal());

      expect(result).toBe("shutdown detected");
    });
  });

  describe("Exercise 6: Shutdown is Idempotent", () => {
    it("should handle multiple shutdowns safely", async () => {
      const result = await Effect.runPromise(Exercises.shutdownIdempotent());

      expect(result.shutdowns).toBe(3);
      expect(result.isShutdown).toBe(true);
    });
  });

  describe("Exercise 7: Drain Before Shutdown", () => {
    it("should drain all items before shutdown", async () => {
      const result = await Effect.runPromise(Exercises.drainAndShutdown());

      expect(result.items).toEqual([1, 2, 3, 4, 5]);
      expect(result.finalSize).toBe(0);
    });
  });

  describe("Cumulative Exercise 1: Graceful Producer", () => {
    it("should stop producing when queue is shutdown", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);

        // Start producer
        const producerFiber = yield* Effect.fork(
          Exercises.createGracefulProducer(queue, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
        );

        // Let some items be produced
        yield* Effect.sleep("25 millis");

        // Shutdown
        yield* Queue.shutdown(queue);

        // Get result
        const produced = yield* Fiber.join(producerFiber);

        return produced;
      });

      const result = await Effect.runPromise(program);

      // Should have produced some but not all items
      expect(result).toBeGreaterThan(0);
      expect(result).toBeLessThan(10);
    });

    it("should produce all items if not shutdown", async () => {
      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(100);

        const produced = yield* Exercises.createGracefulProducer(queue, [1, 2, 3, 4, 5]);

        yield* Queue.shutdown(queue);

        return produced;
      });

      const result = await Effect.runPromise(program);

      expect(result).toBe(5);
    });
  });

  describe("Cumulative Exercise 2: Graceful Consumer", () => {
    it("should process items and exit on shutdown", async () => {
      const processed: number[] = [];

      const program = Effect.gen(function* () {
        const queue = yield* Queue.bounded<number>(10);

        // Add items
        yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

        // Start consumer
        const consumerFiber = yield* Effect.fork(
          Exercises.createGracefulConsumer(queue, (item: number) =>
            Effect.sync(() => {
              processed.push(item);
            })
          )
        );

        // Give time to process
        yield* Effect.sleep("50 millis");

        // Shutdown
        yield* Queue.shutdown(queue);

        // Get count
        const count = yield* Fiber.join(consumerFiber);

        return count;
      });

      const result = await Effect.runPromise(program);

      expect(result).toBe(5);
      expect(processed.sort((a, b) => a - b)).toEqual([1, 2, 3, 4, 5]);
    });
  });

  describe("Cumulative Exercise 3: Coordinated Shutdown", () => {
    it("should gracefully shutdown producer and consumer", async () => {
      const result = await Effect.runPromise(Exercises.coordinatedShutdown());

      // Producer should have produced some items
      expect(result.produced).toBeGreaterThan(0);
      expect(result.produced).toBeLessThanOrEqual(10);

      // Consumer should have consumed some items
      expect(result.consumed).toBeGreaterThan(0);
      expect(result.consumed).toBeLessThanOrEqual(result.produced);
    });
  });

  describe("Cumulative Exercise 4: Multiple Shutdown Waiters", () => {
    it("should notify all waiters on shutdown", async () => {
      const result = await Effect.runPromise(Exercises.multipleShutdownWaiters(5));

      expect(result).toBe(5);
    });

    it("should work with single waiter", async () => {
      const result = await Effect.runPromise(Exercises.multipleShutdownWaiters(1));

      expect(result).toBe(1);
    });

    it("should work with many waiters", async () => {
      const result = await Effect.runPromise(Exercises.multipleShutdownWaiters(10));

      expect(result).toBe(10);
    });
  });
});

// Additional verification tests
describe("Shutdown Behavior Verification", () => {
  it("verifies that take is interrupted by shutdown", async () => {
    const program = Effect.gen(function* () {
      const queue = yield* Queue.bounded<number>(10);

      const takeFiber = yield* Effect.fork(Queue.take(queue));

      yield* Effect.sleep("10 millis");

      yield* Queue.shutdown(queue);

      // Use Fiber.await to get the Exit value, then check if it was interrupted
      const exit = yield* Fiber.await(takeFiber);

      return exit._tag === "Failure" ? "interrupted" : "success";
    });

    const result = await Effect.runPromise(program);
    expect(result).toBe("interrupted");
  });

  it("verifies operations are interrupted after shutdown", async () => {
    const program = Effect.gen(function* () {
      const queue = yield* Queue.bounded<number>(10);

      yield* Queue.offerAll(queue, [1, 2, 3]);

      const sizeBefore = yield* Queue.size(queue);

      yield* Queue.shutdown(queue);

      // In modern Effect, size after shutdown is interrupted
      // We catch the interrupt to verify this behavior
      const sizeAfter = yield* Queue.size(queue).pipe(
        Effect.catchAllCause(() => Effect.succeed(-1)) // -1 indicates interrupt
      );

      return { sizeBefore, sizeAfter };
    });

    const result = await Effect.runPromise(program);
    expect(result.sizeBefore).toBe(3);
    // After shutdown, size is interrupted (returns -1 from our catch)
    expect(result.sizeAfter).toBe(-1);
  });
});
