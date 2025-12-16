# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is an Effect-TS tutorial project focused on mastering the Queue module. It uses a lesson-based structure where learners implement exercises and validate them with tests.

## Commands

```bash
# Run all tests
npm test

# Run tests in watch mode
npm run test:watch

# Run a specific lesson's tests
npm run test:lesson01   # Replace 01 with lesson number (01-07)

# Run challenge tests
npm run test:challenges

# Type check
npm run typecheck
```

To run a single test file:
```bash
npx vitest run src/lessons/01-introduction/exercises.test.ts
```

## Architecture

### Lesson Structure
Each lesson in `src/lessons/` follows this pattern:
- `README.md` - Concepts and explanations
- `examples.ts` - Working code demonstrating concepts
- `exercises.ts` - Functions to implement (exports used by tests)
- `exercises.test.ts` - Tests that validate exercise implementations
- `solutions.ts` - Reference implementations

### Testing Pattern
Tests import functions from `exercises.ts` and run them using Effect's `Effect.runPromise`. Exercises are implemented as Effect-returning functions that use the Queue module.

### Effect-TS Patterns Used
- Generator syntax: `Effect.gen(function* () { ... })`
- Queue operations: `Queue.bounded`, `Queue.offer`, `Queue.take`, `Queue.size`, `Queue.takeAll`, etc.
- Chunk operations for bulk queue results: `Chunk.toReadonlyArray`
- Effect combinators: `Effect.tap`, `Effect.flatMap`, `Effect.all`, `Effect.forEach`

## Key Concepts by Lesson

1. **01-introduction** - Basic queue creation, offer, take
2. **02-creating-queues** - bounded, unbounded, dropping, sliding queues
3. **03-adding-items** - offer, offerAll, back-pressure
4. **04-consuming-items** - take, poll, takeUpTo, takeN, takeAll
5. **05-shutting-down** - shutdown, awaitShutdown
6. **06-enqueue-dequeue** - Enqueue/Dequeue type separation
7. **07-concurrent-patterns** - Fibers, producer/consumer patterns