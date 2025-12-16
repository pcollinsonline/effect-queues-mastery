/**
 * Challenge 03: Message Broker
 *
 * Build a pub/sub message broker using queues:
 * - Multiple topics
 * - Multiple subscribers per topic
 * - Message persistence until all subscribers receive
 * - Broadcast and unicast patterns
 *
 * This challenge focuses on fan-out patterns and queue coordination.
 */

import { Effect, Queue, Fiber, Chunk, Option } from "effect";

// =============================================================================
// Types
// =============================================================================

export interface Message<A> {
  readonly id: string;
  readonly topic: string;
  readonly payload: A;
  readonly timestamp: number;
}

export interface Subscriber<A> {
  readonly id: string;
  readonly receive: () => Effect.Effect<Message<A>>;
  readonly unsubscribe: () => Effect.Effect<void>;
}

export interface BrokerStats {
  readonly totalMessages: number;
  readonly topicCount: number;
  readonly subscriberCount: number;
  readonly messagesPerTopic: Record<string, number>;
}

// =============================================================================
// Challenge: Implement the Message Broker
// =============================================================================

/**
 * Create a message broker with the following requirements:
 *
 * 1. Topics:
 *    - Support multiple topics
 *    - Topics are created automatically when first published to
 *
 * 2. Publishing:
 *    - Publish messages to a topic
 *    - Messages are delivered to all subscribers of that topic
 *
 * 3. Subscribing:
 *    - Subscribe to a topic to receive messages
 *    - Each subscriber gets their own queue
 *    - Messages are copied to all subscriber queues (fan-out)
 *
 * 4. Unsubscribing:
 *    - Subscribers can unsubscribe
 *    - Their queue is shutdown and removed
 *
 * Hints:
 * - Use a Map to track topics and their subscribers
 * - Each subscriber needs their own bounded queue
 * - Publishing means offering to all subscriber queues for that topic
 */

/**
 * Main challenge: Implement the message broker
 */
export const createMessageBroker = <A>(): Effect.Effect<{
  readonly publish: (topic: string, payload: A) => Effect.Effect<void>;
  readonly subscribe: (topic: string) => Effect.Effect<Subscriber<A>>;
  readonly getStats: () => Effect.Effect<BrokerStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> => {
  // TODO: Implement
  //
  // Structure:
  // 1. Create a Map to store topic -> subscriber queues
  // 2. publish: Fan out message to all subscribers of the topic
  // 3. subscribe: Create a new queue for the subscriber, add to topic
  // 4. unsubscribe: Remove queue from topic, shutdown queue
  // 5. Track statistics

  return Effect.succeed({
    publish: (_topic: string, _payload: A) => Effect.void,
    subscribe: (_topic: string): Effect.Effect<Subscriber<A>> =>
      Effect.succeed({
        id: "",
        receive: () =>
          Effect.succeed({
            id: "",
            topic: "",
            payload: undefined as A,
            timestamp: 0,
          }),
        unsubscribe: () => Effect.void,
      }),
    getStats: () =>
      Effect.succeed({
        totalMessages: 0,
        topicCount: 0,
        subscriberCount: 0,
        messagesPerTopic: {},
      }),
    shutdown: () => Effect.void,
  });
};

// =============================================================================
// Reference Solution (collapsed for self-study)
// =============================================================================
// Uncomment to see the solution:
/*
export const createMessageBrokerSolution = <A>(): Effect.Effect<{
  readonly publish: (topic: string, payload: A) => Effect.Effect<void>;
  readonly subscribe: (topic: string) => Effect.Effect<Subscriber<A>>;
  readonly getStats: () => Effect.Effect<BrokerStats>;
  readonly shutdown: () => Effect.Effect<void>;
}> =>
  Effect.gen(function* () {
    // Topic -> Subscriber queues
    const topics = new Map<string, Map<string, Queue.Queue<Message<A>>>>();

    // Stats
    let totalMessages = 0;
    const messagesPerTopic: Record<string, number> = {};
    let subscriberIdCounter = 0;

    const getOrCreateTopic = (topic: string): Map<string, Queue.Queue<Message<A>>> => {
      if (!topics.has(topic)) {
        topics.set(topic, new Map());
        messagesPerTopic[topic] = 0;
      }
      return topics.get(topic)!;
    };

    return {
      publish: (topic: string, payload: A): Effect.Effect<void> =>
        Effect.gen(function* () {
          const subscribers = getOrCreateTopic(topic);

          const message: Message<A> = {
            id: `msg-${++totalMessages}`,
            topic,
            payload,
            timestamp: Date.now(),
          };

          messagesPerTopic[topic] = (messagesPerTopic[topic] || 0) + 1;

          // Fan out to all subscribers
          const offers = Array.from(subscribers.values()).map((queue) =>
            Queue.offer(queue, message)
          );

          yield* Effect.all(offers, { concurrency: "unbounded" });
        }),

      subscribe: (topic: string): Effect.Effect<Subscriber<A>> =>
        Effect.gen(function* () {
          const subscribers = getOrCreateTopic(topic);
          const subscriberId = `sub-${++subscriberIdCounter}`;

          // Create subscriber's queue
          const queue = yield* Queue.bounded<Message<A>>(100);
          subscribers.set(subscriberId, queue);

          const subscriber: Subscriber<A> = {
            id: subscriberId,
            receive: () => Queue.take(queue),
            unsubscribe: () =>
              Effect.gen(function* () {
                subscribers.delete(subscriberId);
                yield* Queue.shutdown(queue);
              }),
          };

          return subscriber;
        }),

      getStats: (): Effect.Effect<BrokerStats> =>
        Effect.succeed({
          totalMessages,
          topicCount: topics.size,
          subscriberCount: Array.from(topics.values()).reduce(
            (sum, subs) => sum + subs.size,
            0
          ),
          messagesPerTopic: { ...messagesPerTopic },
        }),

      shutdown: (): Effect.Effect<void> =>
        Effect.gen(function* () {
          // Shutdown all subscriber queues
          for (const subscribers of topics.values()) {
            for (const queue of subscribers.values()) {
              yield* Queue.shutdown(queue);
            }
          }
          topics.clear();
        }),
    };
  });
*/

// =============================================================================
// Test your implementation
// =============================================================================
export const testMessageBroker = Effect.gen(function* () {
  const broker = yield* createMessageBroker<string>();

  // Create subscribers
  const sub1 = yield* broker.subscribe("news");
  const sub2 = yield* broker.subscribe("news");
  const sub3 = yield* broker.subscribe("sports");

  yield* Effect.log(`Subscriber 1: ${sub1.id}`);
  yield* Effect.log(`Subscriber 2: ${sub2.id}`);
  yield* Effect.log(`Subscriber 3: ${sub3.id}`);

  // Publish messages
  yield* broker.publish("news", "Breaking: Effect-TS is awesome!");
  yield* broker.publish("news", "Update: Queues are powerful");
  yield* broker.publish("sports", "Game tonight at 8pm");

  // Receive messages
  const msg1 = yield* sub1.receive();
  yield* Effect.log(`Sub1 received: ${msg1.payload}`);

  const msg2 = yield* sub2.receive();
  yield* Effect.log(`Sub2 received: ${msg2.payload}`);

  const msg3 = yield* sub3.receive();
  yield* Effect.log(`Sub3 received: ${msg3.payload}`);

  // Check stats
  const stats = yield* broker.getStats();
  yield* Effect.log(`Stats: ${JSON.stringify(stats)}`);

  // Unsubscribe one
  yield* sub1.unsubscribe();

  // Publish again
  yield* broker.publish("news", "Only sub2 should get this");

  // Final stats
  const finalStats = yield* broker.getStats();
  yield* Effect.log(`Final stats: ${JSON.stringify(finalStats)}`);

  // Cleanup
  yield* broker.shutdown();

  return { stats, finalStats };
});

// Uncomment to run:
// Effect.runPromise(testMessageBroker).then(console.log).catch(console.error);
