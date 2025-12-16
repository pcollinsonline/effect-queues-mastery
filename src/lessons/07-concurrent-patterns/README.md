# Lesson 07: Concurrent Patterns with Queues and Fibers

## Overview

Effect Queues are designed for concurrent programming. This lesson explores how to use queues with fibers to build powerful concurrent patterns like producer-consumer, worker pools, and fan-out/fan-in architectures.

## Learning Objectives

By the end of this lesson, you will be able to:

1. Run producers and consumers concurrently using fibers
2. Implement worker pool patterns with multiple consumers
3. Use `Effect.fork` and `Fiber.join` with queues
4. Build fan-out and fan-in patterns
5. Handle graceful shutdown in concurrent queue systems

## Key Concepts

### Fibers and Queues

Fibers are lightweight threads in Effect. Combining them with queues enables:

- **Parallel processing**: Multiple fibers consuming from the same queue
- **Non-blocking producers**: Fork producers to continue other work
- **Coordination**: Queues synchronize work between fibers

### Basic Concurrent Pattern

```typescript
import { Effect, Queue, Fiber } from "effect";

const concurrentProducerConsumer = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(100);

  // Fork producer to run concurrently
  const producerFiber = yield* Effect.fork(
    Effect.gen(function* () {
      for (let i = 1; i <= 100; i++) {
        yield* Queue.offer(queue, i);
      }
      yield* Queue.shutdown(queue);
    })
  );

  // Fork consumer to run concurrently
  const consumerFiber = yield* Effect.fork(
    Effect.gen(function* () {
      let sum = 0;
      while (!(yield* Queue.isShutdown(queue))) {
        const item = yield* Queue.take(queue);
        sum += item;
      }
      return sum;
    })
  );

  // Wait for both to complete
  yield* Fiber.join(producerFiber);
  const result = yield* Fiber.join(consumerFiber);

  return result;
});
```

## Concurrent Patterns

### Pattern 1: Worker Pool

Multiple consumers processing from a single queue:

```typescript
const workerPool = (
  queue: Queue.Dequeue<Task>,
  workerCount: number
): Effect.Effect<void> =>
  Effect.gen(function* () {
    const workers = Array.from({ length: workerCount }, (_, i) =>
      Effect.fork(
        Effect.gen(function* () {
          while (!(yield* Queue.isShutdown(queue))) {
            const task = yield* Queue.take(queue);
            yield* processTask(task, i);
          }
        })
      )
    );

    // Fork all workers
    const fibers = yield* Effect.all(workers);

    // Wait for all workers to complete
    yield* Effect.all(fibers.map(Fiber.join));
  });
```

### Pattern 2: Fan-Out

One producer distributing to multiple queues:

```typescript
const fanOut = <A>(
  items: readonly A[],
  queues: readonly Queue.Enqueue<A>[]
): Effect.Effect<void> =>
  Effect.gen(function* () {
    let index = 0;
    for (const item of items) {
      // Round-robin distribution
      yield* Queue.offer(queues[index % queues.length], item);
      index++;
    }
  });
```

### Pattern 3: Fan-In

Multiple producers feeding a single queue:

```typescript
const fanIn = <A>(
  producers: readonly Effect.Effect<A>[],
  output: Queue.Enqueue<A>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    // Fork all producers
    const fibers = yield* Effect.all(
      producers.map((producer) =>
        Effect.fork(
          Effect.gen(function* () {
            const result = yield* producer;
            yield* Queue.offer(output, result);
          })
        )
      )
    );

    // Wait for all producers
    yield* Effect.all(fibers.map(Fiber.join));
  });
```

### Pattern 4: Pipeline with Concurrent Stages

```typescript
interface PipelineStage<A, B> {
  readonly input: Queue.Dequeue<A>;
  readonly output: Queue.Enqueue<B>;
  readonly transform: (a: A) => B;
  readonly concurrency: number;
}

const runStage = <A, B>(stage: PipelineStage<A, B>): Effect.Effect<void> =>
  Effect.gen(function* () {
    const workers = Array.from({ length: stage.concurrency }, () =>
      Effect.fork(
        Effect.gen(function* () {
          while (!(yield* Queue.isShutdown(stage.input))) {
            const item = yield* Queue.take(stage.input);
            const result = stage.transform(item);
            yield* Queue.offer(stage.output, result);
          }
        })
      )
    );

    const fibers = yield* Effect.all(workers);
    yield* Effect.all(fibers.map(Fiber.join));
  });
```

## Graceful Shutdown

### Coordinated Shutdown Pattern

```typescript
const gracefulShutdown = Effect.gen(function* () {
  const queue = yield* Queue.bounded<Task>(100);

  // Start workers
  const workerFibers = yield* Effect.all(
    Array.from({ length: 4 }, () =>
      Effect.fork(worker(queue))
    )
  );

  // Wait for shutdown signal
  yield* awaitShutdownSignal;

  // Shutdown queue - interrupts waiting takes
  yield* Queue.shutdown(queue);

  // Wait for workers to finish current tasks
  yield* Effect.all(workerFibers.map(Fiber.join));
});
```

### Drain Before Shutdown

```typescript
const drainAndShutdown = (
  queue: Queue.Queue<Task>,
  workers: readonly Fiber.Fiber<void>[]
): Effect.Effect<void> =>
  Effect.gen(function* () {
    // Stop accepting new items (no more offers)
    // Wait until queue is empty
    while ((yield* Queue.size(queue)) > 0) {
      yield* Effect.sleep("100 millis");
    }

    // Now shutdown
    yield* Queue.shutdown(queue);

    // Wait for workers
    yield* Effect.all(workers.map(Fiber.join));
  });
```

## Using Effect.forEach for Concurrency

Effect provides `Effect.forEach` with concurrency options:

```typescript
// Process items concurrently with bounded concurrency
const processWithConcurrency = (
  items: readonly Task[]
): Effect.Effect<Result[]> =>
  Effect.forEach(
    items,
    (task) => processTask(task),
    { concurrency: 4 }
  );
```

## Common Patterns Summary

| Pattern | Use Case | Key Points |
|---------|----------|------------|
| Worker Pool | Parallel task processing | Multiple consumers, single queue |
| Fan-Out | Load distribution | One producer, multiple queues |
| Fan-In | Result aggregation | Multiple producers, single queue |
| Pipeline | Multi-stage processing | Chain of queues with transformations |

## Best Practices

1. **Always handle shutdown**: Use `Queue.isShutdown` in loops
2. **Bound your queues**: Prevent unbounded memory growth
3. **Use `Effect.fork` for parallelism**: Don't block on individual operations
4. **Join fibers**: Ensure all work completes before program ends
5. **Consider backpressure**: Bounded queues naturally provide flow control

## Error Handling in Concurrent Queues

```typescript
const safeWorker = (queue: Queue.Dequeue<Task>): Effect.Effect<void> =>
  Effect.gen(function* () {
    while (!(yield* Queue.isShutdown(queue))) {
      const task = yield* Queue.take(queue);

      // Catch errors to continue processing
      yield* Effect.catchAll(
        processTask(task),
        (error) => Effect.log(`Task failed: ${error}`)
      );
    }
  });
```

## Exercises

Complete the exercises in `exercises.ts` to practice:

1. Creating concurrent producer-consumer systems
2. Implementing worker pools
3. Building fan-out/fan-in patterns
4. Handling graceful shutdown

Run the tests with:

```bash
npm run test:lesson07
```

## Next Steps

You've completed the core queue lessons! Move on to the challenges to apply these concepts in realistic scenarios.
