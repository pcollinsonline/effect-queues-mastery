/**
 * Challenge 01: Task Processor
 *
 * Build a robust task processing system with:
 * - Priority queue support
 * - Concurrent worker pool
 * - Retry logic for failed tasks
 * - Progress tracking
 *
 * This challenge combines concepts from all lessons.
 */

import { Effect, Queue, Fiber, Chunk, Option, Duration } from "effect";

// =============================================================================
// Types
// =============================================================================

export type TaskPriority = "high" | "normal" | "low";

export interface ProcessingTask {
  readonly id: string;
  readonly priority: TaskPriority;
  readonly payload: unknown;
  readonly retryCount: number;
  readonly maxRetries: number;
}

export interface TaskResult {
  readonly taskId: string;
  readonly success: boolean;
  readonly result?: unknown;
  readonly error?: string;
  readonly attempts: number;
}

export interface ProcessorStats {
  readonly processed: number;
  readonly succeeded: number;
  readonly failed: number;
  readonly retried: number;
}

// =============================================================================
// Challenge: Implement the Task Processor
// =============================================================================

/**
 * Create a task processor with the following requirements:
 *
 * 1. Priority Queues:
 *    - Maintain separate queues for high, normal, and low priority tasks
 *    - Workers should check high priority queue first, then normal, then low
 *
 * 2. Worker Pool:
 *    - Support configurable number of concurrent workers
 *    - Each worker processes one task at a time
 *
 * 3. Task Processing:
 *    - Use the provided `processTask` function to process each task
 *    - If processing fails and retryCount < maxRetries, re-queue the task
 *    - Track results in the results queue
 *
 * 4. Graceful Shutdown:
 *    - Process all remaining tasks before shutdown
 *    - Return final statistics
 *
 * Hints:
 * - Use three bounded queues for priorities
 * - Workers should poll all queues in priority order
 * - Track stats using a mutable object in closure
 */

// Provided: Simulates task processing (may fail randomly)
export const processTask = (
  task: ProcessingTask
): Effect.Effect<unknown, Error> => {
  // Simulate 30% failure rate
  if (Math.random() < 0.3) {
    return Effect.fail(new Error(`Processing failed for task ${task.id}`));
  }
  return Effect.succeed({ processed: task.payload });
};

/**
 * Main challenge: Implement the task processor
 */
export const createTaskProcessor = (
  workerCount: number
): Effect.Effect<{
  readonly submit: (task: ProcessingTask) => Effect.Effect<void>;
  readonly getResults: () => Effect.Effect<TaskResult[]>;
  readonly getStats: () => Effect.Effect<ProcessorStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> => {
  // TODO: Implement
  //
  // Structure:
  // 1. Create three bounded queues (high, normal, low priority)
  // 2. Create a results queue
  // 3. Create stats tracking object
  // 4. Create worker function that:
  //    - Polls queues in priority order
  //    - Processes tasks with retry logic
  //    - Updates stats and results
  // 5. Fork worker pool
  // 6. Return control interface

  return Effect.succeed({
    submit: (_task: ProcessingTask) => Effect.void,
    getResults: () => Effect.succeed([]),
    getStats: () =>
      Effect.succeed({
        processed: 0,
        succeeded: 0,
        failed: 0,
        retried: 0,
      }),
    shutdown: () => Effect.void,
  });
};

// =============================================================================
// Reference Solution (collapsed for self-study)
// =============================================================================
// Uncomment to see the solution:
/*
export const createTaskProcessorSolution = (
  workerCount: number
): Effect.Effect<{
  readonly submit: (task: ProcessingTask) => Effect.Effect<void>;
  readonly getResults: () => Effect.Effect<TaskResult[]>;
  readonly getStats: () => Effect.Effect<ProcessorStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> =>
  Effect.gen(function* () {
    // Priority queues
    const highQueue = yield* Queue.bounded<ProcessingTask>(100);
    const normalQueue = yield* Queue.bounded<ProcessingTask>(100);
    const lowQueue = yield* Queue.bounded<ProcessingTask>(100);
    const resultsQueue = yield* Queue.unbounded<TaskResult>();

    // Stats tracking
    const stats = {
      processed: 0,
      succeeded: 0,
      failed: 0,
      retried: 0,
    };

    let isShuttingDown = false;

    // Get queue by priority
    const getQueueByPriority = (priority: TaskPriority) => {
      switch (priority) {
        case "high": return highQueue;
        case "normal": return normalQueue;
        case "low": return lowQueue;
      }
    };

    // Worker function
    const worker = Effect.gen(function* () {
      while (!isShuttingDown) {
        // Poll in priority order
        let task: ProcessingTask | null = null;

        const highTask = yield* Queue.poll(highQueue);
        if (Option.isSome(highTask)) {
          task = highTask.value;
        } else {
          const normalTask = yield* Queue.poll(normalQueue);
          if (Option.isSome(normalTask)) {
            task = normalTask.value;
          } else {
            const lowTask = yield* Queue.poll(lowQueue);
            if (Option.isSome(lowTask)) {
              task = lowTask.value;
            }
          }
        }

        if (task) {
          const result = yield* Effect.catchAll(
            processTask(task),
            (error) => Effect.succeed({ error: error.message })
          );

          if ("error" in result) {
            if (task.retryCount < task.maxRetries) {
              // Retry
              stats.retried++;
              const retryTask = { ...task, retryCount: task.retryCount + 1 };
              yield* Queue.offer(getQueueByPriority(task.priority), retryTask);
            } else {
              // Final failure
              stats.processed++;
              stats.failed++;
              yield* Queue.offer(resultsQueue, {
                taskId: task.id,
                success: false,
                error: result.error,
                attempts: task.retryCount + 1,
              });
            }
          } else {
            // Success
            stats.processed++;
            stats.succeeded++;
            yield* Queue.offer(resultsQueue, {
              taskId: task.id,
              success: true,
              result: result,
              attempts: task.retryCount + 1,
            });
          }
        } else {
          yield* Effect.sleep("10 millis");
        }
      }
    });

    // Start workers
    const workerFibers = yield* Effect.all(
      Array.from({ length: workerCount }, () => Effect.fork(worker))
    );

    return {
      submit: (task: ProcessingTask) =>
        Queue.offer(getQueueByPriority(task.priority), task),

      getResults: () =>
        Effect.gen(function* () {
          const results = yield* Queue.takeAll(resultsQueue);
          return Chunk.toArray(results);
        }),

      getStats: () => Effect.succeed({ ...stats }),

      shutdown: () =>
        Effect.gen(function* () {
          isShuttingDown = true;
          yield* Queue.shutdown(highQueue);
          yield* Queue.shutdown(normalQueue);
          yield* Queue.shutdown(lowQueue);
          yield* Effect.all(workerFibers.map(Fiber.join));
        }),
    };
  });
*/

// =============================================================================
// Test your implementation
// =============================================================================
export const testTaskProcessor = Effect.gen(function* () {
  const processor = yield* createTaskProcessor(3);

  // Submit various tasks
  const tasks: ProcessingTask[] = [
    { id: "1", priority: "high", payload: "urgent", retryCount: 0, maxRetries: 2 },
    { id: "2", priority: "normal", payload: "regular", retryCount: 0, maxRetries: 1 },
    { id: "3", priority: "low", payload: "background", retryCount: 0, maxRetries: 3 },
    { id: "4", priority: "high", payload: "critical", retryCount: 0, maxRetries: 2 },
    { id: "5", priority: "normal", payload: "standard", retryCount: 0, maxRetries: 1 },
  ];

  for (const task of tasks) {
    yield* processor.submit(task);
  }

  // Wait for processing
  yield* Effect.sleep("500 millis");

  // Check stats
  const stats = yield* processor.getStats();
  yield* Effect.log(`Stats: ${JSON.stringify(stats)}`);

  // Get results
  const results = yield* processor.getResults();
  yield* Effect.log(`Results: ${results.length} tasks completed`);

  // Shutdown
  yield* processor.shutdown();

  return { stats, results };
});

// Uncomment to run:
// Effect.runPromise(testTaskProcessor).then(console.log).catch(console.error);
