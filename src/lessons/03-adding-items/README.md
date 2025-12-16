# Lesson 03: Adding Items to a Queue

## Overview

Effect provides two main operations for adding items to a queue: `offer` for single items and `offerAll` for multiple items. Understanding their behavior, especially with bounded queues, is crucial for building responsive applications.

## Learning Objectives

By the end of this lesson, you will be able to:

1. Use `Queue.offer` to add single items
2. Use `Queue.offerAll` to add multiple items efficiently
3. Handle back-pressure scenarios with fibers
4. Understand the return values of offer operations
5. Choose between `offer` and `offerAll` appropriately

## Core Operations

### `Queue.offer`

Adds a single value to the queue.

```typescript
Queue.offer(queue, value): Effect<boolean>
```

**Return value**: `true` if the item was added, `false` for dropping queues when the item was dropped.

**Behavior by queue type**:
- **Bounded**: Suspends if queue is full
- **Unbounded**: Always succeeds immediately
- **Dropping**: Returns `false` if item was dropped
- **Sliding**: Always succeeds (old item removed)

### `Queue.offerAll`

Adds multiple values to the queue at once.

```typescript
Queue.offerAll(queue, iterable): Effect<boolean>
```

**Return value**: Same semantics as `offer`, but for the batch.

**Behavior by queue type**:
- **Bounded**: Suspends until ALL items can be added
- **Unbounded**: Always succeeds immediately
- **Dropping**: May drop some items
- **Sliding**: May remove old items

## Handling Back-Pressure

When using bounded queues, `offer` suspends when the queue is full. To prevent blocking your main fiber:

### Pattern 1: Fork the Offer

```typescript
const program = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(1);
  yield* Queue.offer(queue, 1); // Queue is now full

  // Fork the offer so it doesn't block
  const fiber = yield* Effect.fork(Queue.offer(queue, 2));

  // Do other work or take from queue
  const taken = yield* Queue.take(queue);

  // Wait for offer to complete
  yield* Fiber.join(fiber);

  return taken;
});
```

### Pattern 2: Use Dropping/Sliding Queues

If you don't need back-pressure:

```typescript
const queue = yield* Queue.sliding<number>(100);
// Offers never suspend
yield* Queue.offer(queue, value);
```

### Pattern 3: Check Size Before Offering

```typescript
const program = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);
  const size = yield* Queue.size(queue);

  if (size < 10) {
    yield* Queue.offer(queue, value);
  } else {
    // Handle full queue
  }
});
```

## Using `offerAll`

`offerAll` is more efficient than multiple `offer` calls:

```typescript
// Efficient
yield* Queue.offerAll(queue, [1, 2, 3, 4, 5]);

// Less efficient (multiple operations)
for (const item of [1, 2, 3, 4, 5]) {
  yield* Queue.offer(queue, item);
}
```

### offerAll with Arrays and Iterables

```typescript
// From array
const items = [1, 2, 3, 4, 5];
yield* Queue.offerAll(queue, items);

// From Set
const set = new Set([1, 2, 3]);
yield* Queue.offerAll(queue, set);

// From generator
function* range(start: number, end: number) {
  for (let i = start; i <= end; i++) {
    yield i;
  }
}
yield* Queue.offerAll(queue, range(1, 10));
```

## Return Values

Understanding the return value of `offer`:

```typescript
const program = Effect.gen(function* () {
  const droppingQueue = yield* Queue.dropping<number>(2);

  const r1 = yield* Queue.offer(droppingQueue, 1); // true
  const r2 = yield* Queue.offer(droppingQueue, 2); // true
  const r3 = yield* Queue.offer(droppingQueue, 3); // false (dropped)

  return { r1, r2, r3 };
});
```

## Common Patterns

### Batch Producer

```typescript
const batchProducer = (queue: Queue.Queue<number>, batches: number[][]) =>
  Effect.gen(function* () {
    for (const batch of batches) {
      yield* Queue.offerAll(queue, batch);
    }
  });
```

### Conditional Offering

```typescript
const offerIfNotFull = <A>(
  queue: Queue.Queue<A>,
  value: A
): Effect.Effect<boolean> =>
  Effect.gen(function* () {
    const size = yield* Queue.size(queue);
    // Note: There's a race condition here in concurrent scenarios
    // For bounded queues, this is illustrative only
    if (size < 10) {
      return yield* Queue.offer(queue, value);
    }
    return false;
  });
```

### Timeout on Offer

```typescript
import { Effect, Queue, Duration } from "effect";

const offerWithTimeout = <A>(
  queue: Queue.Queue<A>,
  value: A,
  timeout: Duration.Duration
): Effect.Effect<boolean, never, never> =>
  Effect.gen(function* () {
    const result = yield* Queue.offer(queue, value).pipe(
      Effect.timeout(timeout),
      Effect.option
    );
    return result._tag === "Some" ? result.value : false;
  });
```

## Exercises

Complete the exercises in `exercises.ts` to practice:

1. Using `offer` to add single items
2. Using `offerAll` to add multiple items
3. Handling the offer return value
4. Working with back-pressure
5. Combining offer operations

Run the tests with:

```bash
npm run test:lesson03
```

## Cumulative Exercise

This lesson includes a cumulative exercise that combines:
- Queue creation (Lesson 02)
- Basic operations (Lesson 01)
- Batch offering (Lesson 03)

## Next Steps

In the next lesson, you'll learn about the various ways to consume items from a queue.
