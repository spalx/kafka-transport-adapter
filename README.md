# kafka-transport-adapter

A `@spalx/transport-pkg` transport that broadcasts actions over Kafka. It finds the broker through
service discovery, under the name `kafka`.

```ts
import { KafkaTransportAdapter } from '@spalx/kafka-transport-adapter';

const adapter = new KafkaTransportAdapter('orders');
```

The first argument is the Kafka client id. The adapter consumes under the group `<clientId>-group`.

## Signing in

To connect to a broker that requires SASL, pass kafkajs's SASL options. They are handed to kafkajs
unchanged:

```ts
const adapter = new KafkaTransportAdapter('orders', {
  sasl: { mechanism: 'scram-sha-512', username: 'orders', password: process.env.KAFKA_PASSWORD! },
});
```

Without `sasl` the client connects without signing in.

## Failed events

When a consumed event's handler throws, or the event isn't valid JSON, the adapter never rejects to kafkajs: a
rejection would retry the same event until the consumer restarts, and stall every event behind it. Instead it keeps
the event in a dead-letter topic, if you give it one, and moves on:

```ts
const adapter = new KafkaTransportAdapter('orders', { deadLetterTopic: 'orders.dead-letter' });
```

The dead letter is the event's value, key and headers, unchanged, plus these headers:

| Header | Value |
|---|---|
| `dead-letter-topic` | the topic it was consumed from |
| `dead-letter-partition` | its partition |
| `dead-letter-offset` | its offset there |
| `dead-letter-error-type` | the error's class name, such as `SyntaxError` |
| `dead-letter-failed-at` | when it failed, as an ISO time |

The error's message isn't stored; the log line has it. The client needs permission to write the topic. Without
`deadLetterTopic`, or when writing to it fails, the event is dropped and the failure logged. Events are never retried
automatically: replaying one is a person's decision, by publishing its value to the topic in `dead-letter-topic`.

## Logs

A sent or received event logs its topic, correlation id and size in bytes, never its body:
`Message received: orders.did_ship <correlation id> (412 bytes)`.

## Telemetry

When the process registers an OpenTelemetry SDK, the adapter reports through `@opentelemetry/api`; without one, these
calls do nothing.

- **The span:** the kafkajs instrumentation's `process <topic>` span gets `transport.outcome`: `ok`, `dead_lettered`
  or `dropped`. A failure sets its status to ERROR and `error.type` to the error's class name, without the message.
- **The counter:** `transport.events.consumed` {`action`, `outcome`}, where `action` is the topic. It is created on the
  first consumed event, so the meter provider must be registered before then.
