# Effect Queues Mastery

A comprehensive, hands-on tutorial for mastering **Queues** in [Effect-TS](https://effect.website).

## What You'll Learn

This tutorial provides a structured path from Queue fundamentals to advanced concurrent patterns. By the end, you'll have a deep understanding of:

- Creating different types of queues (bounded, unbounded, dropping, sliding)
- Adding items with `offer` and `offerAll`
- Consuming items with `take`, `poll`, `takeUpTo`, `takeN`, and `takeAll`
- Graceful shutdown with `shutdown` and `awaitShutdown`
- Type-safe producer/consumer separation with `Enqueue` and `Dequeue`
- Real-world concurrent patterns including producer/consumer pipelines

## Prerequisites

- Node.js 20+
- Basic understanding of TypeScript
- Familiarity with Effect fundamentals (Effect type, generators, basic operations)

## Getting Started

```bash
# Install dependencies
npm install

# Run all tests
npm test

# Run tests in watch mode
npm run test:watch

# Run a specific lesson's tests
npm run test:lesson01
```

## Project Structure

```
effect-queues-mastery/
├── src/
│   ├── lessons/
│   │   ├── 01-introduction/          # Queue basics & motivation
│   │   ├── 02-creating-queues/       # Different queue types
│   │   ├── 03-adding-items/          # offer & offerAll
│   │   ├── 04-consuming-items/       # take, poll, takeUpTo, takeN, takeAll
│   │   ├── 05-shutting-down/         # shutdown & awaitShutdown
│   │   ├── 06-enqueue-dequeue/       # Type-safe producer/consumer separation
│   │   └── 07-concurrent-patterns/   # Fibers, back-pressure, real patterns
│   └── challenges/                   # Real-world challenges
│       ├── 01-task-processor/
│       ├── 02-rate-limiter/
│       ├── 03-message-broker/
│       └── 04-work-stealing/
├── package.json
├── tsconfig.json
├── vitest.config.ts
└── README.md
```

## How to Use This Tutorial

### Recommended Approach

1. **Read the lesson README** - Each lesson contains a `README.md` with concepts, objectives, and explanations.

2. **Study the examples** - Look at `examples.ts` files to see concepts in action.

3. **Complete the exercises** - Open `exercises.ts` and implement the solutions. Each exercise has clear instructions.

4. **Run the tests** - Validate your solutions by running the tests:
   ```bash
   npm run test:lesson01  # Replace with appropriate lesson number
   ```

5. **Compare with solutions** - If stuck, check the `solutions.ts` file.

### Lesson Progression

Each lesson builds on previous knowledge:

| Lesson | Topic | Key Concepts |
|--------|-------|--------------|
| 01 | Introduction | What queues are, why use them, basic offer/take |
| 02 | Creating Queues | bounded, unbounded, dropping, sliding strategies |
| 03 | Adding Items | offer, offerAll, back-pressure behavior |
| 04 | Consuming Items | take, poll, takeUpTo, takeN, takeAll |
| 05 | Shutting Down | shutdown, awaitShutdown, graceful termination |
| 06 | Enqueue/Dequeue | Type-safe separation, API design patterns |
| 07 | Concurrent Patterns | Producer/consumer, fan-out/fan-in, fibers |

### Final Challenges

After completing all lessons, test your mastery with real-world challenges:

1. **Task Processor** - Build a job queue with concurrent workers
2. **Rate Limiter** - Implement request throttling with queues
3. **Message Broker** - Create a pub/sub system with multiple channels
4. **Work Stealing** - Advanced pattern with multiple queue coordination

## Testing Your Knowledge

All exercises have corresponding tests. Your goal is to make the tests pass:

```bash
# Run all tests
npm test

# Run tests for a specific lesson
npm run test:lesson03

# Run challenge tests
npm run test:challenges
```

## Tips for Success

1. **Don't skip lessons** - Each builds on the previous
2. **Type the code yourself** - Avoid copy/paste to build muscle memory
3. **Experiment** - Modify examples and observe behavior
4. **Use the Effect DevTools** - Enable tracing to visualize fiber behavior
5. **Read the official docs** - This tutorial complements, not replaces, the [Effect documentation](https://effect.website/docs/concurrency/queue/)

## Common Gotchas

- **Back-pressure**: Bounded queues will suspend `offer` when full
- **Empty queues**: `take` suspends on empty queues; use `poll` for non-blocking
- **Shutdown behavior**: After shutdown, operations return immediately
- **Fiber coordination**: Use `Effect.fork` when offer/take might block

## Resources

- [Effect Queue Documentation](https://effect.website/docs/concurrency/queue/)
- [Effect-TS GitHub](https://github.com/Effect-TS)
- [Effect Discord](https://discord.gg/effect-ts)

## Demo
`pnpm dlx tsx src/demo.ts`

## License

MIT
