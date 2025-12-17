import { Effect, FiberSet, Queue, Console, Schedule } from "effect";

// =============================================================================
// 1. Define the BackgroundWork service
// =============================================================================

export class BackgroundWork extends Effect.Service<BackgroundWork>()(
    "app/BackgroundWork",
    {
        scoped: Effect.gen(function* () {
            // Create a bounded queue - will apply back-pressure at 3 items
            const queue = yield* Queue.bounded<string>(3);

            // Think of FiberSet as a "fiber registry" with two ways to register:
            //   - run: "Here's some work - please start it and register the resulting fiber"
            //   - add: "Here's a fiber I already started - please register it"
            // we'll use the former for our producers and consumers
            // Separate FiberSets for producers and consumers
            // (precise types, independent control)

            // offer returns boolean, timeout logs and returns void
            const producerFibers = yield* FiberSet.make<boolean | void, never>();

            // processQueue returns void
            const consumerFibers = yield* FiberSet.make<void, never>();
            // Note: Using `never` for errors means we use `awaitEmpty` in the finalizer.
            // If consumers can fail (e.g., FiberSet.make<void, ProcessingError>()),
            // use `FiberSet.join` instead to propagate errors during shutdown.

            // Start the consumer loop as a background fiber
            // FiberSet.run takes an Effect and:
            // - forks it into a new fiber
            // - adds that fiber in the FiberSet
            // - (when the fiber completes, removes it from the FiberSet)
            // - returns the fiber
            yield* FiberSet.run(consumerFibers, processQueue(queue));

            // Cleanup on scope close (e.g., SIGTERM)
            yield* Effect.addFinalizer(() =>
                Effect.gen(function* () {
                    yield* Console.log("Shutting down BackgroundWork...");

                    // 1. Wait for in-flight producer fibers to complete
                    //    (ensures all accepted requests make it into the queue)
                    yield* Console.log("Waiting for pending offers to complete...");
                    yield* FiberSet.awaitEmpty(producerFibers);

                    // 2. Wait for all items to be taken from the queue
                    //    (note: the consumer may still be processing the last item)
                    yield* Effect.repeat(
                        Effect.gen(function* () {
                            const size = yield* Queue.size(queue);
                            yield* Effect.when(
                                Console.log(`Waiting for ${size} item(s) to be taken...`),
                                () => size > 0
                            );
                            return size === 0;
                        }),
                        { until: (done) => done, schedule: Schedule.spaced("500 millis") }
                    );

                    // 3. Shut down the queue
                    //    (signals no more items; next Queue.take will be interrupted)
                    yield* Queue.shutdown(queue);

                    // 4. Wait for consumer to finish processing current item and exit
                    //    (shutdown does NOT interrupt in-progress work, only blocked takes)
                    yield* FiberSet.awaitEmpty(consumerFibers);

                    yield* Console.log("BackgroundWork shutdown complete");
                })
            );

            const fireAndForget = (item: string) =>
                // FiberSet.run takes an Effect and:
                // - forks it into a new fiber
                // - adds that fiber in the FiberSet
                // - (when the fiber completes, removes it from the FiberSet)
                // - returns the fiber
                FiberSet.run(
                    producerFibers,
                    Queue.offer(queue, item).pipe(
                        Effect.timeoutFail({
                            duration: "10 millis",
                            onTimeout: () => new Error(`Offer timed out - queue full`)
                        }),
                        Effect.catchAll((error) => Console.warn(error.message))
                    )
                )

            // Return the public interface - fully encapsulated
            return {
                fireAndForget
            };
        }),
    }
) {}

// =============================================================================
// 2. The processQueue consumer - runs forever until queue is shut down
// =============================================================================

// Simulate processing that can fail
const processItem = (item: string): Effect.Effect<void, Error> =>
    Effect.gen(function* () {
        yield* Console.log(`Processing: ${item}`);
        yield* Effect.sleep("2000 millis");
        // Simulate occasional failures
        if (item.endsWith("req-3")) {
            yield* Effect.fail(new Error("Simulated processing error"));
        }
    });

const processQueue = (queue: Queue.Dequeue<string>): Effect.Effect<void> =>
    Effect.forever(
        Effect.gen(function* () {
            const item = yield* Queue.take(queue);
            // Handle errors per-item so one failure doesn't crash the consumer
            yield* processItem(item).pipe(
                Effect.catchAll((error) =>
                    Console.error(`Failed to process ${item}: ${error.message}`)
                )
            );
        })
    ).pipe(
        // When queue shuts down, Queue.take is interrupted
        // and the fiber completes - this catches that gracefully
        Effect.catchAllCause(() => Console.log("Consumer stopped"))
    );

// =============================================================================
// 3. Example HTTP handler that enqueues work
// =============================================================================

const handleRequest = (requestId: string) =>
    Effect.gen(function* () {
        const { fireAndForget } = yield* BackgroundWork;

        yield* fireAndForget(`Request ${requestId}`);

        return { status: "accepted", requestId };
    });

// =============================================================================
// 4. Main program - simulates some requests
// =============================================================================

const main = Effect.gen(function* () {
    yield* Console.log("Starting application...");

    // Simulate 10 HTTP requests arriving rapidly
    for (let i = 1; i <= 10; i++) {
        const response = yield* handleRequest(`req-${i}`);
        yield* Effect.sleep(100); // Requests arrive every 100ms
        yield* Console.log(`Handler returned: ${JSON.stringify(response)}`);
    }

    // Short wait - finalizer will drain remaining items
    yield* Effect.sleep("3 seconds");

    yield* Console.log("Application exiting...");
    // Scope closes here -> finalizer runs -> graceful shutdown
});

// =============================================================================
// 5. Run it
// =============================================================================

Effect.runPromise(
    main.pipe(
        Effect.provide(BackgroundWork.Default),
        Effect.scoped  // Required because BackgroundWork uses `scoped`
    )
);
