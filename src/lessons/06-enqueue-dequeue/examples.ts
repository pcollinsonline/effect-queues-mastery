/**
 * Lesson 06: Type-Safe Access with Enqueue and Dequeue - Examples
 *
 * Demonstrates type-safe producer/consumer separation using
 * Enqueue and Dequeue types.
 */

import { Effect, Queue, Fiber, Chunk, Option } from "effect";

/**
 * Example 1: Basic Enqueue Usage
 *
 * Shows how to use Enqueue for producer-only access.
 */
export const basicEnqueueExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(10);

  // Create producer function that only accepts Enqueue
  const produce = (output: Queue.Enqueue<string>, messages: string[]): Effect.Effect<number> =>
    Effect.gen(function* () {
      for (const msg of messages) {
        yield* Queue.offer(output, msg);
      }
      return messages.length;
    });

  // Pass queue as Enqueue
  const produced = yield* produce(queue, ["hello", "world", "effect"]);

  // Verify by consuming
  const items = yield* Queue.takeAll(queue);

  return {
    produced,
    items: Chunk.toArray(items),
  };
});

/**
 * Example 2: Basic Dequeue Usage
 *
 * Shows how to use Dequeue for consumer-only access.
 */
export const basicDequeueExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Add items first
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  // Create consumer function that only accepts Dequeue
  const consume = (input: Queue.Dequeue<number>, count: number): Effect.Effect<number[]> =>
    Effect.gen(function* () {
      const results: number[] = [];
      for (let i = 0; i < count; i++) {
        const item = yield* Queue.take(input);
        results.push(item);
      }
      return results;
    });

  // Pass queue as Dequeue
  const consumed = yield* consume(queue, 5);

  return consumed;
});

/**
 * Example 3: Separated Producer and Consumer
 *
 * Full example with type-safe separation.
 */
interface Task {
  readonly id: number;
  readonly name: string;
}

export const separatedProducerConsumer = Effect.gen(function* () {
  const queue = yield* Queue.bounded<Task>(10);

  // Producer: only Enqueue access
  const taskProducer = (
    output: Queue.Enqueue<Task>,
    tasks: Task[]
  ): Effect.Effect<number> =>
    Effect.gen(function* () {
      for (const task of tasks) {
        yield* Queue.offer(output, task);
      }
      return tasks.length;
    });

  // Consumer: only Dequeue access
  const taskConsumer = (
    input: Queue.Dequeue<Task>,
    count: number
  ): Effect.Effect<Task[]> =>
    Effect.gen(function* () {
      const processed: Task[] = [];
      for (let i = 0; i < count; i++) {
        const task = yield* Queue.take(input);
        processed.push(task);
      }
      return processed;
    });

  const tasks: Task[] = [
    { id: 1, name: "Build UI" },
    { id: 2, name: "Write tests" },
    { id: 3, name: "Deploy" },
  ];

  // Producer gets Enqueue view
  const produced = yield* taskProducer(queue, tasks);

  // Consumer gets Dequeue view
  const processed = yield* taskConsumer(queue, 3);

  return { produced, processed };
});

/**
 * Example 4: Pipeline with Enqueue/Dequeue
 *
 * Multi-stage pipeline using type-safe access.
 */
export const pipelineExample = Effect.gen(function* () {
  const inputQueue = yield* Queue.bounded<number>(10);
  const outputQueue = yield* Queue.bounded<number>(10);

  // Stage 1: Producer (Enqueue only)
  const producer = (output: Queue.Enqueue<number>): Effect.Effect<void> =>
    Effect.gen(function* () {
      for (let i = 1; i <= 5; i++) {
        yield* Queue.offer(output, i);
      }
    });

  // Stage 2: Transformer (Dequeue input, Enqueue output)
  const transformer = (
    input: Queue.Dequeue<number>,
    output: Queue.Enqueue<number>,
    count: number
  ): Effect.Effect<void> =>
    Effect.gen(function* () {
      for (let i = 0; i < count; i++) {
        const n = yield* Queue.take(input);
        yield* Queue.offer(output, n * 2); // Double each number
      }
    });

  // Stage 3: Consumer (Dequeue only)
  const consumer = (
    input: Queue.Dequeue<number>,
    count: number
  ): Effect.Effect<number[]> =>
    Effect.gen(function* () {
      const results: number[] = [];
      for (let i = 0; i < count; i++) {
        results.push(yield* Queue.take(input));
      }
      return results;
    });

  yield* producer(inputQueue);
  yield* transformer(inputQueue, outputQueue, 5);
  const results = yield* consumer(outputQueue, 5);

  return results; // [2, 4, 6, 8, 10]
});

/**
 * Example 5: Concurrent Producer/Consumer with Types
 *
 * Multiple producers and consumers with type-safe access.
 */
export const concurrentTypeSafe = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(20);

  // Multiple producers
  const producer = (id: number, output: Queue.Enqueue<string>): Effect.Effect<void> =>
    Effect.gen(function* () {
      for (let i = 1; i <= 3; i++) {
        yield* Queue.offer(output, `P${id}-${i}`);
        yield* Effect.sleep("5 millis");
      }
    });

  // Consumer
  const consumer = (input: Queue.Dequeue<string>, count: number): Effect.Effect<string[]> =>
    Effect.gen(function* () {
      const items: string[] = [];
      for (let i = 0; i < count; i++) {
        items.push(yield* Queue.take(input));
      }
      return items;
    });

  // Start 2 producers
  const p1 = yield* Effect.fork(producer(1, queue));
  const p2 = yield* Effect.fork(producer(2, queue));

  // Wait for producers
  yield* Fiber.join(p1);
  yield* Fiber.join(p2);

  // Consume all
  const results = yield* consumer(queue, 6);

  return results.sort();
});

/**
 * Example 6: Factory Pattern
 *
 * Create producer/consumer pair from single queue.
 */
export const factoryPatternExample = Effect.gen(function* () {
  interface ProducerConsumerPair<ItemType> {
    readonly producer: Queue.Enqueue<ItemType>;
    readonly consumer: Queue.Dequeue<ItemType>;
    readonly shutdown: Effect.Effect<void>;
  }

  const createPair = <ItemType>(
    capacity: number
  ): Effect.Effect<ProducerConsumerPair<ItemType>> =>
    Effect.gen(function* () {
      const queue = yield* Queue.bounded<ItemType>(capacity);
      return {
        producer: queue,
        consumer: queue,
        shutdown: Queue.shutdown(queue),
      };
    });

  const pair = yield* createPair<number>(10);

  // Use producer interface
  yield* Queue.offer(pair.producer, 1);
  yield* Queue.offer(pair.producer, 2);

  // Use consumer interface
  const a = yield* Queue.take(pair.consumer);
  const b = yield* Queue.take(pair.consumer);

  yield* pair.shutdown;

  return [a, b];
});

/**
 * Example 7: Service Layer with Typed Queues
 *
 * Real-world service pattern.
 */
interface LogEntry {
  readonly level: "info" | "warn" | "error";
  readonly message: string;
  readonly timestamp: number;
}

export const serviceLayerExample = Effect.gen(function* () {
  const logQueue = yield* Queue.bounded<LogEntry>(100);

  // Logger service: only needs Enqueue
  const logger = (output: Queue.Enqueue<LogEntry>) => ({
    info: (message: string) =>
      Queue.offer(output, { level: "info", message, timestamp: Date.now() }),
    warn: (message: string) =>
      Queue.offer(output, { level: "warn", message, timestamp: Date.now() }),
    error: (message: string) =>
      Queue.offer(output, { level: "error", message, timestamp: Date.now() }),
  });

  // Log processor: only needs Dequeue
  const processLogs = (input: Queue.Dequeue<LogEntry>): Effect.Effect<LogEntry[]> =>
    Effect.gen(function* () {
      const logs: LogEntry[] = [];
      while (true) {
        const maybeLog = yield* Queue.poll(input);
        if (Option.isNone(maybeLog)) break;
        logs.push(maybeLog.value);
      }
      return logs;
    });

  // Use the logger
  const log = logger(logQueue);
  yield* log.info("Application started");
  yield* log.warn("Resource low");
  yield* log.error("Connection failed");

  // Process logs
  const processed = yield* processLogs(logQueue);

  return processed.map((l) => `[${l.level}] ${l.message}`);
});

/**
 * Example 8: Type-Safe Enqueue Operations
 *
 * Shows all operations available on Enqueue.
 */
export const enqueueOperationsExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  const enqueue: Queue.Enqueue<number> = queue;

  // Available on Enqueue:
  const offerResult = yield* Queue.offer(enqueue, 1);
  const offerAllResult = yield* Queue.offerAll(enqueue, [2, 3, 4]);
  const size = yield* Queue.size(enqueue);
  const isShutdown = yield* Queue.isShutdown(enqueue);

  // Clean up
  yield* Queue.shutdown(enqueue);
  yield* Queue.awaitShutdown(enqueue);

  return {
    offerResult,
    offerAllResult,
    sizeAfterOffers: size,
    wasShutdownBefore: isShutdown,
  };
});

/**
 * Example 9: Type-Safe Dequeue Operations
 *
 * Shows all operations available on Dequeue.
 */
export const dequeueOperationsExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  const dequeue: Queue.Dequeue<number> = queue;

  // Available on Dequeue:
  const taken = yield* Queue.take(dequeue);
  const polled = yield* Queue.poll(dequeue);
  const takeUpToResult = yield* Queue.takeUpTo(dequeue, 2);
  const size = yield* Queue.size(dequeue);
  const isShutdown = yield* Queue.isShutdown(dequeue);
  const remaining = yield* Queue.takeAll(dequeue);

  // Clean up
  yield* Queue.shutdown(dequeue);

  return {
    taken,
    polled: Option.isSome(polled) ? polled.value : null,
    takeUpTo: Chunk.toArray(takeUpToResult),
    sizeAfterOperations: size,
    wasShutdownBefore: isShutdown,
    remaining: Chunk.toArray(remaining),
  };
});

/**
 * Example 10: Type Narrowing Benefits
 *
 * Shows compile-time safety of type narrowing.
 */
export const typeNarrowingExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<string>(10);

  // This function can ONLY produce - enforced at compile time
  const safeProducer = (output: Queue.Enqueue<string>): Effect.Effect<void> =>
    Effect.gen(function* () {
      yield* Queue.offer(output, "item1");
      yield* Queue.offer(output, "item2");

      // These would be compile errors:
      // yield* Queue.take(output);      // Error: Property 'take' does not exist
      // yield* Queue.poll(output);      // Error: Property 'poll' does not exist
      // yield* Queue.takeAll(output);   // Error: Property 'takeAll' does not exist
    });

  // This function can ONLY consume - enforced at compile time
  const safeConsumer = (input: Queue.Dequeue<string>): Effect.Effect<string[]> =>
    Effect.gen(function* () {
      const items: string[] = [];
      const chunk = yield* Queue.takeAll(input);
      return Chunk.toArray(chunk);

      // These would be compile errors:
      // yield* Queue.offer(input, "x"); // Error: Property 'offer' does not exist
      // yield* Queue.offerAll(input, []); // Error: Property 'offerAll' does not exist
    });

  yield* safeProducer(queue);
  const result = yield* safeConsumer(queue);

  yield* Queue.shutdown(queue);

  return result;
});

// Run all examples
const main = Effect.gen(function* () {
  console.log("=== Example 1: Basic Enqueue ===");
  const ex1 = yield* basicEnqueueExample;
  console.log(ex1);

  console.log("\n=== Example 2: Basic Dequeue ===");
  const ex2 = yield* basicDequeueExample;
  console.log(ex2);

  console.log("\n=== Example 3: Separated Producer/Consumer ===");
  const ex3 = yield* separatedProducerConsumer;
  console.log(ex3);

  console.log("\n=== Example 4: Pipeline ===");
  const ex4 = yield* pipelineExample;
  console.log(ex4);

  console.log("\n=== Example 5: Concurrent Type-Safe ===");
  const ex5 = yield* concurrentTypeSafe;
  console.log(ex5);

  console.log("\n=== Example 6: Factory Pattern ===");
  const ex6 = yield* factoryPatternExample;
  console.log(ex6);

  console.log("\n=== Example 7: Service Layer ===");
  const ex7 = yield* serviceLayerExample;
  console.log(ex7);

  console.log("\n=== Example 8: Enqueue Operations ===");
  const ex8 = yield* enqueueOperationsExample;
  console.log(ex8);

  console.log("\n=== Example 9: Dequeue Operations ===");
  const ex9 = yield* dequeueOperationsExample;
  console.log(ex9);

  console.log("\n=== Example 10: Type Narrowing ===");
  const ex10 = yield* typeNarrowingExample;
  console.log(ex10);
});

// Uncomment to run:
// Effect.runPromise(main);
