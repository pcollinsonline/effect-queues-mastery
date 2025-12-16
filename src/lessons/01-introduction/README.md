# Lesson 01: Introduction to Effect Queues

## Overview

A `Queue` in Effect is a lightweight, in-memory data structure for managing asynchronous workflows with built-in back-pressure. It provides a type-safe, purely functional way to coordinate between different parts of your application.

## Learning Objectives

By the end of this lesson, you will be able to:

1. Explain what an Effect Queue is and when to use one
2. Create a basic bounded queue
3. Add items to a queue using `Queue.offer`
4. Remove items from a queue using `Queue.take`
5. Check the current size of a queue

## Why Use Queues?

Queues are essential for:

- **Decoupling producers and consumers** - Separate the code that generates work from the code that processes it
- **Managing back-pressure** - Automatically slow down producers when consumers can't keep up
- **Coordinating concurrent operations** - Safely share data between fibers
- **Building pipelines** - Create efficient data processing workflows

## Core Concepts

### The Queue Type

```typescript
Queue<A>
```

A `Queue<A>` stores values of type `A`. It's parameterized by a single type representing the items it holds.

### Basic Operations

| Operation | Description |
|-----------|-------------|
| `Queue.bounded(n)` | Creates a queue that holds up to `n` items |
| `Queue.offer(queue, value)` | Adds a value to the queue |
| `Queue.take(queue)` | Removes and returns the oldest value |
| `Queue.size(queue)` | Returns the current number of items |

### How It Works

1. **Creating**: `Queue.bounded<number>(100)` creates an Effect that, when run, produces a queue
2. **Offering**: Items are added to the back of the queue (FIFO - First In, First Out)
3. **Taking**: Items are removed from the front of the queue
4. **Back-pressure**: When a bounded queue is full, `offer` will suspend until space is available

## Example

```typescript
import { Effect, Queue } from "effect";

const program = Effect.gen(function* () {
  // Create a bounded queue with capacity 100
  const queue = yield* Queue.bounded<number>(100);

  // Add items
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);
  yield* Queue.offer(queue, 3);

  // Check size
  const size = yield* Queue.size(queue);
  console.log(`Queue size: ${size}`); // Queue size: 3

  // Take items (FIFO order)
  const first = yield* Queue.take(queue);
  const second = yield* Queue.take(queue);

  console.log(`First: ${first}, Second: ${second}`); // First: 1, Second: 2

  return yield* Queue.size(queue); // Returns 1
});

Effect.runPromise(program).then(console.log); // 1
```

## Key Points to Remember

1. **Creating a queue returns an Effect** - You must `yield*` or run it to get the actual queue
2. **Queues are mutable** - Unlike most Effect data structures, queues hold mutable state
3. **Operations are Effects** - `offer`, `take`, etc. return Effects that must be executed
4. **FIFO ordering** - Items come out in the order they went in
5. **Type safety** - The queue type parameter ensures only compatible items can be added

## Common Patterns

### Basic Producer/Consumer

```typescript
const producer = (queue: Queue.Queue<number>) =>
  Effect.gen(function* () {
    for (let i = 0; i < 10; i++) {
      yield* Queue.offer(queue, i);
    }
  });

const consumer = (queue: Queue.Queue<number>) =>
  Effect.gen(function* () {
    const value = yield* Queue.take(queue);
    console.log(`Consumed: ${value}`);
    return value;
  });
```

## Exercises

Complete the exercises in `exercises.ts` to practice:

1. Creating a bounded queue
2. Adding a single item
3. Taking items in FIFO order
4. Checking queue size
5. Basic producer/consumer pattern

Run the tests with:

```bash
npm run test:lesson01
```

## Next Steps

In the next lesson, you'll learn about the different types of queues (bounded, unbounded, dropping, sliding) and when to use each one.
