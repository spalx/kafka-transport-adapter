import { Message } from 'kafkajs';

export type ConsumedEventOutcome = 'ok' | 'dead_lettered' | 'dropped';

export type TopicHandler = (message: object) => Promise<void>;

export type DeadLetterWriter = (topic: string, message: Message) => Promise<void>;
