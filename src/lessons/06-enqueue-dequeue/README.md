# Lesson 06: Type-Safe Access with Enqueue and Dequeue

## Overview

Effect provides `Queue.Enqueue<A>` and `Queue.Dequeue<A>` types for type-safe producer/consumer separation. These types restrict access to only the operations needed, improving code safety and clarity.

## Learning Objectives

By the end of this lesson, you will be able to:

1. Understand the relationship between `Queue`, `Enqueue`, and `Dequeue`
2. Use `Enqueue<A>` to restrict access to producer operations only
3. Use `Dequeue<A>` to restrict access to consumer operations only
4. Apply type-safe access patterns in producer/consumer architectures
5. Implement clean separation of concerns with queue types

## Type Hierarchy

```
Queue<A> = Enqueue<A> & Dequeue<A>
```

A full `Queue<A>` implements both interfaces:

| Type | Available Operations |
|------|---------------------|
| `Queue<A>` | All operations (offer, take, poll, etc.) |
| `Enqueue<A>` | `offer`, `offerAll`, `size`, `isShutdown`, `shutdown`, `awaitShutdown` |
| `Dequeue<A>` | `take`, `takeAll`, `takeUpTo`, `poll`, `size`, `isShutdown`, `shutdown`, `awaitShutdown` |

## Why Use Enqueue and Dequeue?

### Type Safety
Prevents accidental misuse of queue operations:

```typescript
// A producer can't accidentally consume items
const producer = (queue: Queue.Enqueue<Task>) => {
  // queue.take(queue) // Type error! take not available
  return Queue.offer(queue, newTask);
};

// A consumer can't accidentally produce items
const consumer = (queue: Queue.Dequeue<Task>) => {
  // queue.offer(queue, task) // Type error! offer not available
  return Queue.take(queue);
};
```

### Clean Architecture
Expresses intent clearly in function signatures:

```typescript
// Clear: this function only produces
const logProducer = (output: Queue.Enqueue<LogEntry>): Effect.Effect<void> => ...

// Clear: this function only consumes
const logConsumer = (input: Queue.Dequeue<LogEntry>): Effect.Effect<void> => ...
```

### Dependency Injection
Allows flexible testing and composition:

```typescript
// Production: uses full queue
const prodQueue = yield* Queue.bounded<Task>(100);

// Test: can provide mock enqueue/dequeue
const testEnqueue: Queue.Enqueue<Task> = ...
```

## Converting Between Types

A `Queue<A>` can be used anywhere an `Enqueue<A>` or `Dequeue<A>` is expected:

```typescript
const queue: Queue.Queue<number> = yield* Queue.bounded<number>(10);

// Implicit conversion - no cast needed
const enqueue: Queue.Enqueue<number> = queue;
const dequeue: Queue.Dequeue<number> = queue;
```

## Code Examples

### Producer-Consumer Separation

```typescript
import { Effect, Queue } from "effect";

// Producer only needs Enqueue
const numberProducer = (
  output: Queue.Enqueue<number>,
  count: number
): Effect.Effect<number> =>
  Effect.gen(function* () {
    for (let i = 1; i <= count; i++) {
      yield* Queue.offer(output, i);
    }
    return count;
  });

// Consumer only needs Dequeue
const numberConsumer = (
  input: Queue.Dequeue<number>,
  count: number
): Effect.Effect<number[]> =>
  Effect.gen(function* () {
    const results: number[] = [];
    for (let i = 0; i < count; i++) {
      const n = yield* Queue.take(input);
      results.push(n);
    }
    return results;
  });

// Main program uses full Queue
const main = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(10);

  // Pass as Enqueue to producer
  yield* numberProducer(queue, 5);

  // Pass as Dequeue to consumer
  const results = yield* numberConsumer(queue, 5);

  return results; // [1, 2, 3, 4, 5]
});
```

### Pipeline Pattern

```typescript
interface Message {
  readonly id: string;
  readonly content: string;
}

// Stage 1: Receives messages (Enqueue only)
const messageReceiver = (
  output: Queue.Enqueue<Message>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    // Receive messages from external source
    yield* Queue.offer(output, { id: "1", content: "Hello" });
    yield* Queue.offer(output, { id: "2", content: "World" });
  });

// Stage 2: Processes messages (Dequeue input, Enqueue output)
const messageProcessor = (
  input: Queue.Dequeue<Message>,
  output: Queue.Enqueue<Message>
): Effect.Effect<void> =>
  Effect.gen(function* () {
    while (true) {
      const msg = yield* Queue.take(input);
      const processed = { ...msg, content: msg.content.toUpperCase() };
      yield* Queue.offer(output, processed);
    }
  });

// Stage 3: Outputs messages (Dequeue only)
const messageSink = (
  input: Queue.Dequeue<Message>
): Effect.Effect<Message[]> =>
  Effect.gen(function* () {
    const messages: Message[] = [];
    while (messages.length < 2) {
      messages.push(yield* Queue.take(input));
    }
    return messages;
  });
```

### Service Layer Pattern

```typescript
// Service interface using Dequeue
interface TaskService {
  readonly taskQueue: Queue.Dequeue<Task>;
  readonly processTask: (task: Task) => Effect.Effect<void>;
}

// Producer has no access to task processing
interface TaskSubmitter {
  readonly submit: Queue.Enqueue<Task>;
}

// Implementation provides both views of the same queue
const createTaskSystem = Effect.gen(function* () {
  const queue = yield* Queue.bounded<Task>(100);

  const submitter: TaskSubmitter = { submit: queue };
  const service: TaskService = {
    taskQueue: queue,
    processTask: (task) => Effect.log(`Processing: ${task.id}`)
  };

  return { submitter, service };
});
```

## Common Patterns

### Read-Only Queue View

```typescript
// Expose only dequeue operations to consumers
const createReadOnlyQueue = <A>(
  queue: Queue.Queue<A>
): Queue.Dequeue<A> => queue;
```

### Write-Only Queue View

```typescript
// Expose only enqueue operations to producers
const createWriteOnlyQueue = <A>(
  queue: Queue.Queue<A>
): Queue.Enqueue<A> => queue;
```

### Controlled Access Factory

```typescript
const createProducerConsumerPair = <A>(capacity: number) =>
  Effect.gen(function* () {
    const queue = yield* Queue.bounded<A>(capacity);

    return {
      producer: queue as Queue.Enqueue<A>,
      consumer: queue as Queue.Dequeue<A>,
      // Keep full queue private for shutdown
      shutdown: () => Queue.shutdown(queue)
    };
  });
```

## Operations Available on Each Type

### Enqueue<A> Operations

```typescript
// Adding items
Queue.offer(enqueue, value): Effect<boolean>
Queue.offerAll(enqueue, values): Effect<boolean>

// Status
Queue.size(enqueue): Effect<number>
Queue.isShutdown(enqueue): Effect<boolean>

// Lifecycle
Queue.shutdown(enqueue): Effect<void>
Queue.awaitShutdown(enqueue): Effect<void>
```

### Dequeue<A> Operations

```typescript
// Removing items
Queue.take(dequeue): Effect<A>
Queue.takeAll(dequeue): Effect<Chunk<A>>
Queue.takeUpTo(dequeue, n): Effect<Chunk<A>>
Queue.poll(dequeue): Effect<Option<A>>

// Status
Queue.size(dequeue): Effect<number>
Queue.isShutdown(dequeue): Effect<boolean>

// Lifecycle
Queue.shutdown(dequeue): Effect<void>
Queue.awaitShutdown(dequeue): Effect<void>
```

## Exercises

Complete the exercises in `exercises.ts` to practice:

1. Creating producers with Enqueue
2. Creating consumers with Dequeue
3. Building pipelines with type-safe separation
4. Implementing producer-consumer architectures

Run the tests with:

```bash
npm run test:lesson06
```

## Cumulative Exercises

This lesson includes exercises combining Enqueue/Dequeue with concepts from previous lessons.

## Next Steps

In the next lesson, you'll learn about concurrent patterns with queues using fibers.
