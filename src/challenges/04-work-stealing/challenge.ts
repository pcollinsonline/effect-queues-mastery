/**
 * Challenge 04: Work Stealing Queue
 *
 * Build a work-stealing scheduler using queues:
 * - Each worker has its own local queue
 * - Workers can steal from other workers when idle
 * - Load balancing across workers
 *
 * This is an advanced challenge combining multiple queue patterns.
 */

import { Effect, Queue, Fiber, Chunk, Option } from "effect";

// =============================================================================
// Types
// =============================================================================

export interface WorkItem {
  readonly id: string;
  readonly complexity: number; // Higher = more work
  readonly data: unknown;
}

export interface WorkResult {
  readonly itemId: string;
  readonly workerId: number;
  readonly processingTime: number;
  readonly wasStolen: boolean;
}

export interface WorkerStats {
  readonly workerId: number;
  readonly processed: number;
  readonly stolen: number;
  readonly stolenFrom: number;
}

export interface SchedulerStats {
  readonly totalProcessed: number;
  readonly totalStolen: number;
  readonly workerStats: WorkerStats[];
}

// =============================================================================
// Challenge: Implement the Work-Stealing Scheduler
// =============================================================================

/**
 * Create a work-stealing scheduler with the following requirements:
 *
 * 1. Worker Queues:
 *    - Each worker has its own bounded queue
 *    - New work is added to a global queue
 *    - Workers pull from global queue first
 *
 * 2. Work Stealing:
 *    - When a worker's local queue is empty AND global queue is empty:
 *      - Try to steal from another worker's queue
 *      - Use takeUpTo to steal a batch of work
 *    - Mark stolen items appropriately
 *
 * 3. Load Balancing:
 *    - Distribute work from global queue to workers
 *    - Workers with less work should steal more
 *
 * 4. Processing:
 *    - Simulate processing based on complexity
 *    - Track which worker processed each item
 *    - Track whether item was stolen
 *
 * Hints:
 * - Use an array of worker queues
 * - Global queue distributes to worker queues
 * - Workers check: local queue -> global queue -> steal from others
 * - Use Queue.size to find workers with most work to steal from
 */

/**
 * Main challenge: Implement the work-stealing scheduler
 */
export const createWorkStealingScheduler = (
  workerCount: number
): Effect.Effect<{
  readonly submit: (item: WorkItem) => Effect.Effect<void>;
  readonly submitBatch: (items: readonly WorkItem[]) => Effect.Effect<void>;
  readonly getResults: () => Effect.Effect<WorkResult[]>;
  readonly getStats: () => Effect.Effect<SchedulerStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> => {
  // TODO: Implement
  //
  // Structure:
  // 1. Create global queue for incoming work
  // 2. Create array of worker queues (one per worker)
  // 3. Create results queue
  // 4. Track stats per worker
  // 5. Fork distributor fiber (global -> worker queues)
  // 6. Fork worker fibers with stealing logic
  // 7. Return control interface

  return Effect.succeed({
    submit: (_item: WorkItem) => Effect.void,
    submitBatch: (_items: readonly WorkItem[]) => Effect.void,
    getResults: () => Effect.succeed([]),
    getStats: () =>
      Effect.succeed({
        totalProcessed: 0,
        totalStolen: 0,
        workerStats: [],
      }),
    shutdown: () => Effect.void,
  });
};

// =============================================================================
// Reference Solution (collapsed for self-study)
// =============================================================================
// Uncomment to see the solution:
/*
export const createWorkStealingSchedulerSolution = (
  workerCount: number
): Effect.Effect<{
  readonly submit: (item: WorkItem) => Effect.Effect<void>;
  readonly submitBatch: (items: readonly WorkItem[]) => Effect.Effect<void>;
  readonly getResults: () => Effect.Effect<WorkResult[]>;
  readonly getStats: () => Effect.Effect<SchedulerStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> =>
  Effect.gen(function* () {
    // Global queue for incoming work
    const globalQueue = yield* Queue.bounded<WorkItem>(1000);

    // Per-worker queues
    const workerQueues: Queue.Queue<{ item: WorkItem; stolen: boolean }>[] = [];
    for (let i = 0; i < workerCount; i++) {
      workerQueues.push(yield* Queue.bounded(100));
    }

    // Results queue
    const resultsQueue = yield* Queue.unbounded<WorkResult>();

    // Per-worker stats
    const workerStats: WorkerStats[] = Array.from(
      { length: workerCount },
      (_, i) => ({
        workerId: i,
        processed: 0,
        stolen: 0,
        stolenFrom: 0,
      })
    );

    let isShuttingDown = false;

    // Distributor: moves work from global to worker queues
    const distributorFiber = yield* Effect.fork(
      Effect.gen(function* () {
        let nextWorker = 0;
        while (!isShuttingDown) {
          const maybeItem = yield* Queue.poll(globalQueue);
          if (Option.isSome(maybeItem)) {
            // Round-robin distribution
            yield* Queue.offer(workerQueues[nextWorker], {
              item: maybeItem.value,
              stolen: false,
            });
            nextWorker = (nextWorker + 1) % workerCount;
          } else {
            yield* Effect.sleep("5 millis");
          }
        }
      })
    );

    // Process work item (simulate based on complexity)
    const processItem = (
      item: WorkItem,
      workerId: number,
      wasStolen: boolean
    ): Effect.Effect<WorkResult> =>
      Effect.gen(function* () {
        const startTime = Date.now();
        // Simulate work based on complexity
        yield* Effect.sleep(`${item.complexity * 5} millis`);
        const processingTime = Date.now() - startTime;

        return {
          itemId: item.id,
          workerId,
          processingTime,
          wasStolen,
        };
      });

    // Find best queue to steal from (most items)
    const findStealTarget = (currentWorker: number): Effect.Effect<number | null> =>
      Effect.gen(function* () {
        let bestTarget: number | null = null;
        let maxSize = 0;

        for (let i = 0; i < workerCount; i++) {
          if (i === currentWorker) continue;
          const size = yield* Queue.size(workerQueues[i]);
          if (size > maxSize) {
            maxSize = size;
            bestTarget = i;
          }
        }

        return maxSize > 1 ? bestTarget : null;
      });

    // Worker fiber
    const createWorker = (workerId: number): Effect.Effect<void> =>
      Effect.gen(function* () {
        const myQueue = workerQueues[workerId];

        while (!isShuttingDown) {
          // Try local queue first
          const maybeLocal = yield* Queue.poll(myQueue);

          if (Option.isSome(maybeLocal)) {
            const { item, stolen } = maybeLocal.value;
            const result = yield* processItem(item, workerId, stolen);
            yield* Queue.offer(resultsQueue, result);
            workerStats[workerId].processed++;
            if (stolen) {
              workerStats[workerId].stolen++;
            }
          } else {
            // Try to steal
            const stealTarget = yield* findStealTarget(workerId);

            if (stealTarget !== null) {
              const stolen = yield* Queue.takeUpTo(workerQueues[stealTarget], 2);
              const stolenItems = Chunk.toArray(stolen);

              if (stolenItems.length > 0) {
                workerStats[stealTarget].stolenFrom += stolenItems.length;

                // Process stolen items
                for (const { item } of stolenItems) {
                  const result = yield* processItem(item, workerId, true);
                  yield* Queue.offer(resultsQueue, result);
                  workerStats[workerId].processed++;
                  workerStats[workerId].stolen++;
                }
              }
            }

            yield* Effect.sleep("10 millis");
          }
        }
      });

    // Start workers
    const workerFibers = yield* Effect.all(
      Array.from({ length: workerCount }, (_, i) =>
        Effect.fork(createWorker(i))
      )
    );

    return {
      submit: (item: WorkItem): Effect.Effect<void> =>
        Queue.offer(globalQueue, item).pipe(Effect.asVoid),

      submitBatch: (items: readonly WorkItem[]): Effect.Effect<void> =>
        Queue.offerAll(globalQueue, items).pipe(Effect.asVoid),

      getResults: (): Effect.Effect<WorkResult[]> =>
        Effect.gen(function* () {
          const results = yield* Queue.takeAll(resultsQueue);
          return Chunk.toArray(results);
        }),

      getStats: (): Effect.Effect<SchedulerStats> =>
        Effect.succeed({
          totalProcessed: workerStats.reduce((sum, w) => sum + w.processed, 0),
          totalStolen: workerStats.reduce((sum, w) => sum + w.stolen, 0),
          workerStats: workerStats.map((w) => ({ ...w })),
        }),

      shutdown: (): Effect.Effect<void> =>
        Effect.gen(function* () {
          isShuttingDown = true;
          yield* Queue.shutdown(globalQueue);
          for (const q of workerQueues) {
            yield* Queue.shutdown(q);
          }
          yield* Fiber.interrupt(distributorFiber);
          yield* Effect.all(workerFibers.map(Fiber.interrupt));
        }),
    };
  });
*/

// =============================================================================
// Test your implementation
// =============================================================================
export const testWorkStealingScheduler = Effect.gen(function* () {
  const scheduler = yield* createWorkStealingScheduler(4);

  // Submit batch of work with varying complexity
  const workItems: WorkItem[] = [
    { id: "1", complexity: 1, data: "quick" },
    { id: "2", complexity: 5, data: "medium" },
    { id: "3", complexity: 10, data: "complex" },
    { id: "4", complexity: 1, data: "quick" },
    { id: "5", complexity: 2, data: "simple" },
    { id: "6", complexity: 8, data: "heavy" },
    { id: "7", complexity: 1, data: "quick" },
    { id: "8", complexity: 3, data: "moderate" },
    { id: "9", complexity: 1, data: "quick" },
    { id: "10", complexity: 15, data: "very complex" },
  ];

  yield* scheduler.submitBatch(workItems);

  // Wait for processing
  yield* Effect.sleep("1000 millis");

  // Check results
  const results = yield* scheduler.getResults();
  yield* Effect.log(`Processed ${results.length} items`);

  const stolenCount = results.filter((r) => r.wasStolen).length;
  yield* Effect.log(`Stolen items: ${stolenCount}`);

  // Check stats
  const stats = yield* scheduler.getStats();
  yield* Effect.log(`Total processed: ${stats.totalProcessed}`);
  yield* Effect.log(`Total stolen: ${stats.totalStolen}`);

  for (const ws of stats.workerStats) {
    yield* Effect.log(
      `Worker ${ws.workerId}: processed=${ws.processed}, stolen=${ws.stolen}, stolenFrom=${ws.stolenFrom}`
    );
  }

  // Shutdown
  yield* scheduler.shutdown();

  return { results, stats };
});

// Uncomment to run:
// Effect.runPromise(testWorkStealingScheduler).then(console.log).catch(console.error);
