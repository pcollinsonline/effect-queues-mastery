# Lesson 02: Creating Different Queue Types

## Overview

Effect provides four different queue creation strategies, each with unique behavior when the queue reaches capacity. Understanding these strategies is essential for choosing the right queue for your use case.

## Learning Objectives

By the end of this lesson, you will be able to:

1. Explain the differences between bounded, unbounded, dropping, and sliding queues
2. Choose the appropriate queue type for different scenarios
3. Create each type of queue using the Effect Queue API
4. Predict the behavior of each queue type when capacity is exceeded

## Queue Types

### 1. Bounded Queue (`Queue.bounded`)

A bounded queue has a fixed maximum capacity. When full, `offer` operations **suspend** until space becomes available.

```typescript
const queue = yield* Queue.bounded<number>(100);
```

**Behavior when full**: Back-pressure (suspends the producer)

**Use cases**:
- Producer/consumer scenarios where you want to slow down producers
- Memory-constrained environments
- When you need guaranteed delivery of all items

**Performance tip**: Use power-of-2 capacities (2, 4, 8, 16, 32, etc.) for optimal performance due to the underlying ring buffer implementation.

### 2. Unbounded Queue (`Queue.unbounded`)

An unbounded queue has no capacity limit. `offer` operations never suspend.

```typescript
const queue = yield* Queue.unbounded<number>();
```

**Behavior when "full"**: Never full - keeps growing

**Use cases**:
- When you trust producers won't overwhelm the system
- Event queues where you don't want to lose events
- Small, controlled data sets

**Warning**: Can lead to memory issues if producers significantly outpace consumers!

### 3. Dropping Queue (`Queue.dropping`)

A dropping queue has a fixed capacity. When full, **new items are silently discarded**.

```typescript
const queue = yield* Queue.dropping<number>(100);
```

**Behavior when full**: Drops new items, keeps old items

**Use cases**:
- Real-time data where old data is still valuable
- Sampling scenarios (keep first N items)
- When dropping occasional items is acceptable

### 4. Sliding Queue (`Queue.sliding`)

A sliding queue has a fixed capacity. When full, **oldest items are removed** to make room for new ones.

```typescript
const queue = yield* Queue.sliding<number>(100);
```

**Behavior when full**: Removes oldest items, keeps newest items

**Use cases**:
- Real-time data where recent data is most valuable
- Sliding window computations
- "Latest N items" scenarios
- When you always want the most recent data

## Comparison Table

| Queue Type | When Full | Items Preserved | Suspends Producer |
|------------|-----------|-----------------|-------------------|
| Bounded | Suspends `offer` | All items | Yes |
| Unbounded | N/A (never full) | All items | No |
| Dropping | Drops new items | Old items | No |
| Sliding | Removes old items | New items | No |

## Visual Examples

### Bounded Queue (capacity: 3)

```
Initial:    [1] [2] [3]  (full)
offer(4):   SUSPENDS until space available
after take: [2] [3] [4]
```

### Dropping Queue (capacity: 3)

```
Initial:    [1] [2] [3]  (full)
offer(4):   [1] [2] [3]  (4 is dropped)
offer(5):   [1] [2] [3]  (5 is dropped)
```

### Sliding Queue (capacity: 3)

```
Initial:    [1] [2] [3]  (full)
offer(4):   [2] [3] [4]  (1 is removed)
offer(5):   [3] [4] [5]  (2 is removed)
```

## Code Examples

### Comparing Behaviors

```typescript
import { Effect, Queue, Fiber } from "effect";

// Bounded: Will suspend when full
const boundedDemo = Effect.gen(function* () {
  const queue = yield* Queue.bounded<number>(2);
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);
  // Next offer would suspend! Need to fork or take first
  const fiber = yield* Effect.fork(Queue.offer(queue, 3));
  yield* Queue.take(queue); // Makes room
  yield* Fiber.join(fiber);
  return yield* Queue.size(queue); // 2
});

// Dropping: New items are discarded
const droppingDemo = Effect.gen(function* () {
  const queue = yield* Queue.dropping<number>(2);
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);
  yield* Queue.offer(queue, 3); // Silently dropped
  const first = yield* Queue.take(queue);
  return first; // 1 (oldest preserved)
});

// Sliding: Old items are removed
const slidingDemo = Effect.gen(function* () {
  const queue = yield* Queue.sliding<number>(2);
  yield* Queue.offer(queue, 1);
  yield* Queue.offer(queue, 2);
  yield* Queue.offer(queue, 3); // 1 is removed
  const first = yield* Queue.take(queue);
  return first; // 2 (oldest remaining)
});
```

## Choosing the Right Queue

```
Do you need all items delivered?
├── Yes → Do producers need back-pressure?
│         ├── Yes → Bounded
│         └── No → Unbounded (careful with memory!)
└── No → Is recent data more important?
         ├── Yes → Sliding
         └── No → Dropping
```

## Exercises

Complete the exercises in `exercises.ts` to practice:

1. Creating each type of queue
2. Understanding dropping behavior
3. Understanding sliding behavior
4. Choosing appropriate queue types for scenarios

Run the tests with:

```bash
npm run test:lesson02
```

## Cumulative Exercise

This lesson includes a cumulative exercise that combines concepts from Lesson 01 and this lesson.

## Next Steps

In the next lesson, you'll learn about the different ways to add items to queues, including `offer` and `offerAll`.
