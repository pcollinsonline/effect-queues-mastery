# Lesson 05: Shutting Down a Queue

## Overview

Queues support graceful shutdown through `Queue.shutdown` and `Queue.awaitShutdown`. Understanding these operations is essential for proper resource management and clean application termination.

## Learning Objectives

By the end of this lesson, you will be able to:

1. Shut down a queue using `Queue.shutdown`
2. Wait for shutdown using `Queue.awaitShutdown`
3. Check if a queue is shut down using `Queue.isShutdown`
4. Handle shutdown scenarios in producer/consumer patterns
5. Implement graceful shutdown in concurrent applications

## Shutdown Operations

### `Queue.shutdown`

Interrupts all waiting `offer` and `take` operations and marks the queue as shut down.

```typescript
Queue.shutdown(queue): Effect<void>
```

**Effects**:
- All suspended `offer` operations are interrupted
- All suspended `take` operations are interrupted
- Future `offer` operations return immediately
- Future `take` operations return immediately

### `Queue.awaitShutdown`

Waits until the queue has been shut down.

```typescript
Queue.awaitShutdown(queue): Effect<void>
```

**Use case**: Waiting for cleanup in another fiber.

### `Queue.isShutdown`

Checks if the queue has been shut down.

```typescript
Queue.isShutdown(queue): Effect<boolean>
```

**Use case**: Conditional logic based on shutdown state.

## Shutdown Behavior

After shutdown:

| Operation | Behavior |
|-----------|----------|
| `offer` | Returns immediately (no item added) |
| `take` | Interrupts waiting fibers |
| `poll` | Returns `None` |
| `size` | Returns current size (may be > 0) |
| `shutdown` | No-op (already shut down) |

## Code Examples

### Basic Shutdown

```typescript
import { Effect, Queue, Fiber } from "effect";

const basicShutdown = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);

  // Check before shutdown
  const beforeShutdown = yield* Queue.isShutdown(queue); // false

  // Shut down the queue
  yield* Queue.shutdown(queue);

  // Check after shutdown
  const afterShutdown = yield* Queue.isShutdown(queue); // true

  return { beforeShutdown, afterShutdown };
});
```

### Shutdown with Waiting Consumers

```typescript
const shutdownWithConsumers = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Start a consumer that will wait for items
  const consumerFiber = yield* Effect.fork(
    Effect.gen(function* () {
      const item = yield* Queue.take(queue);
      return item;
    })
  );

  // Give the consumer time to start waiting
  yield* Effect.sleep("10 millis");

  // Shutdown the queue - this interrupts the consumer
  yield* Queue.shutdown(queue);

  // The consumer fiber was interrupted
  const result = yield* Fiber.join(consumerFiber).pipe(
    Effect.catchAll(() => Effect.succeed("interrupted"))
  );

  return result; // "interrupted"
});
```

### Graceful Shutdown Pattern

```typescript
const gracefulShutdown = <A>(
  queue: Queue.Queue<A>,
  processItem: (item: A) => Effect.Effect<void>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    // Process remaining items
    while (!(yield* Queue.isShutdown(queue))) {
      const maybeItem = yield* Queue.poll(queue);
      if (Option.isSome(maybeItem)) {
        yield* processItem(maybeItem.value);
      } else {
        break; // Queue is empty
      }
    }
  });
```

### Wait for Shutdown

```typescript
const waitForShutdownExample = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Fork a waiter
  const waiterFiber = yield* Effect.fork(
    Effect.gen(function* () {
      yield* Queue.awaitShutdown(queue);
      return "shutdown complete";
    })
  );

  // Do some work
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);

  // Shutdown
  yield* Queue.shutdown(queue);

  // Wait for waiter to notice
  const result = yield* Fiber.join(waiterFiber);
  return result; // "shutdown complete"
});
```

## Common Patterns

### Producer with Shutdown Check

```typescript
const producerWithShutdown = <A>(
  queue: Queue.Queue<A>,
  items: readonly A[]
): Effect.Effect<number> =>
  Effect.gen(function* () {
    let produced = 0;

    for (const item of items) {
      if (yield* Queue.isShutdown(queue)) {
        break;
      }
      yield* Queue.offer(queue, item);
      produced++;
    }

    return produced;
  });
```

### Consumer Loop with Graceful Exit

```typescript
const consumerLoop = <A>(
  queue: Queue.Queue<A>,
  process: (item: A) => Effect.Effect<void>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    while (true) {
      if (yield* Queue.isShutdown(queue)) {
        return;
      }

      const maybeItem = yield* Queue.poll(queue);
      if (Option.isNone(maybeItem)) {
        yield* Effect.sleep("10 millis");
        continue;
      }

      yield* process(maybeItem.value);
    }
  });
```

## Exercises

Complete the exercises in `exercises.ts` to practice:

1. Using shutdown and isShutdown
2. Using awaitShutdown
3. Handling shutdown in consumers
4. Implementing graceful shutdown patterns

Run the tests with:

```bash
npm run test:lesson05
```

## Cumulative Exercise

This lesson includes exercises combining shutdown with previous concepts.

## Next Steps

In the next lesson, you'll learn about type-safe producer/consumer separation using `Enqueue` and `Dequeue`.
