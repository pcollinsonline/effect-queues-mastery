# Lesson 04: Consuming Items from a Queue

## Overview

Effect provides multiple ways to consume items from a queue, each suited to different scenarios. Understanding these operations helps you build efficient and responsive consumers.

## Learning Objectives

By the end of this lesson, you will be able to:

1. Use `Queue.take` to remove and retrieve items (with suspension)
2. Use `Queue.poll` for non-blocking item retrieval
3. Use `Queue.takeUpTo` for batch retrieval up to a maximum
4. Use `Queue.takeN` for exact batch retrieval (with suspension)
5. Use `Queue.takeAll` to drain all current items
6. Choose the appropriate consumption method for your use case

## Consumption Operations

### `Queue.take`

Removes and returns the oldest item. **Suspends** if the queue is empty.

```typescript
Queue.take(queue): Effect<A>
```

**Best for**: Continuous consumers that should wait for items.

### `Queue.poll`

Returns `Option<A>` - `Some(value)` if an item exists, `None` if empty. **Never suspends**.

```typescript
Queue.poll(queue): Effect<Option<A>>
```

**Best for**: Non-blocking checks, polling patterns, optional consumption.

### `Queue.takeUpTo`

Takes up to `n` items. Returns immediately with available items (may be fewer than `n`). **Never suspends**.

```typescript
Queue.takeUpTo(queue, n): Effect<Chunk<A>>
```

**Best for**: Batch processing where you want whatever is available.

### `Queue.takeN`

Takes exactly `n` items. **Suspends** until `n` items are available.

```typescript
Queue.takeN(queue, n): Effect<Chunk<A>>
```

**Best for**: Batch processing where you need exact batch sizes.

### `Queue.takeAll`

Takes all currently available items. **Never suspends**.

```typescript
Queue.takeAll(queue): Effect<Chunk<A>>
```

**Best for**: Draining a queue, processing all pending items at once.

## Comparison Table

| Operation | Suspends | Returns | Use When |
|-----------|----------|---------|----------|
| `take` | Yes (if empty) | Single item | Continuous consumption |
| `poll` | No | `Option<A>` | Non-blocking check |
| `takeUpTo(n)` | No | Up to n items | Partial batch processing |
| `takeN(n)` | Yes (until n available) | Exactly n items | Fixed batch processing |
| `takeAll` | No | All items | Queue draining |

## Code Examples

### Basic take vs poll

```typescript
import { Effect, Queue, Option } from "effect";

const compareOperations = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // poll on empty queue - returns None
  const pollEmpty = yield* Queue.poll(queue); // None

  // Add an item
  yield* Queue.offer(queue, 42);

  // poll with item - returns Some(42)
  const pollWithItem = yield* Queue.poll(queue); // Some(42)

  // Add another item
  yield* Queue.offer(queue, 100);

  // take always returns the value (or suspends)
  const taken = yield* Queue.take(queue); // 100

  return { pollEmpty, pollWithItem, taken };
});
```

### Batch Operations

```typescript
const batchOperations = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(20);

  // Add 5 items
  yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

  // takeUpTo(10) - gets up to 10, but only 5 available
  const upTo10 = yield* Queue.takeUpTo(queue, 10);
  // Chunk(1, 2, 3, 4, 5)

  // Add more items
  yield* Queue.offerAll(queue, [6, 7, 8, 9, 10, 11, 12]);

  // takeN(3) - gets exactly 3
  const exactly3 = yield* Queue.takeN(queue, 3);
  // Chunk(6, 7, 8)

  // takeAll - gets everything remaining
  const rest = yield* Queue.takeAll(queue);
  // Chunk(9, 10, 11, 12)

  return { upTo10, exactly3, rest };
});
```

### Continuous Consumer Pattern

```typescript
const continuousConsumer = <A>(
  queue: Queue.Queue<A>,
  process: (item: A) => Effect.Effect<void>
): Effect.Effect<never> =>
  Effect.gen(function* () {
    while (true) {
      const item = yield* Queue.take(queue); // Waits for items
      yield* process(item);
    }
  });
```

### Polling Pattern

```typescript
const pollWithInterval = <A>(
  queue: Queue.Queue<A>,
  interval: Duration
): Effect.Effect<A[]> =>
  Effect.gen(function* () {
    const items: A[] = [];

    while (true) {
      const result = yield* Queue.poll(queue);
      if (Option.isNone(result)) break;
      items.push(result.value);
    }

    if (items.length === 0) {
      yield* Effect.sleep(interval);
      return yield* pollWithInterval(queue, interval);
    }

    return items;
  });
```

### Batch Consumer Pattern

```typescript
const batchConsumer = <A>(
  queue: Queue.Queue<A>,
  batchSize: number,
  processBatch: (items: readonly A[]) => Effect.Effect<void>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    // Wait for exactly batchSize items
    const batch = yield* Queue.takeN(queue, batchSize);
    yield* processBatch([...batch]);
  });
```

## Converting Chunk to Array

The batch operations return `Chunk<A>`. To convert to an array:

```typescript
import { Chunk } from "effect";

const chunk = yield* Queue.takeAll(queue);
const array = Chunk.toArray(chunk);

// Or spread
const array2 = [...chunk];
```

## Exercises

Complete the exercises in `exercises.ts` to practice:

1. Using take and poll appropriately
2. Batch consumption with takeUpTo and takeN
3. Draining queues with takeAll
4. Building consumer patterns

Run the tests with:

```bash
npm run test:lesson04
```

## Cumulative Exercise

This lesson includes a cumulative exercise that combines:
- Queue creation (Lesson 02)
- Adding items (Lesson 03)
- Various consumption strategies (Lesson 04)

## Next Steps

In the next lesson, you'll learn how to gracefully shut down queues.
