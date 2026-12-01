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
