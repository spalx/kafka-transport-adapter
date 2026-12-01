import { SASLOptions } from 'kafkajs';

export interface KafkaTransportAdapterOptions {
  // Passed unchanged to kafkajs. Without it the client connects without signing in.
  sasl?: SASLOptions;
}
