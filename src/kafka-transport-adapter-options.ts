import { SASLOptions } from 'kafkajs';

export interface KafkaTransportAdapterOptions {
  // Passed unchanged to kafkajs. Without it the client connects without signing in.
  sasl?: SASLOptions;
  // Where an event whose handler failed is kept, unchanged. The client needs permission to write it. Without it, such
  // an event is dropped.
  deadLetterTopic?: string;
}
