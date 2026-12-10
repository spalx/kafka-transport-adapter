import { EachMessagePayload, IHeaders } from 'kafkajs';
import { Counter, SpanStatusCode, metrics, trace } from '@opentelemetry/api';
import { kafkaLogger } from '@spalx/common-loggers-pkg';

import {
  DEAD_LETTER_HEADERS,
  ERROR_TYPE_ATTRIBUTE,
  EVENTS_CONSUMED_METRIC,
  OUTCOME_ATTRIBUTE,
  TELEMETRY_SCOPE,
} from '../constants/consumed-message.constants';
import { ConsumedEventOutcome, DeadLetterWriter, TopicHandler } from '../interfaces/consumed-message.interface';

// Never throws: a rejected eachMessage would make kafkajs retry the same event forever and stall its partition.
class ConsumedMessageProcessor {
  // The metrics API has no stand-in provider, so a meter taken before the SDK registers would stay a no-op for good.
  private static eventsCounter: Counter | undefined;

  constructor(
    private readonly deadLetterTopic: string | undefined,
    private readonly writeDeadLetter: DeadLetterWriter
  ) {}

  async process(payload: EachMessagePayload, handler: TopicHandler): Promise<void> {
    const { topic, message } = payload;
    const text = message.value?.toString('utf8') ?? '';
    const parsed = this.parse(text);
    const correlationId = this.correlationIdOf(parsed.body);

    kafkaLogger.info(`Message received: ${topic} ${correlationId} (${Buffer.byteLength(text)} bytes)`);

    try {
      if (parsed.error !== undefined) {
        throw parsed.error;
      }
      await handler(parsed.body as object);
      kafkaLogger.info(`Message processed: ${topic} ${correlationId}`);
      this.record(topic, 'ok');
    } catch (error) {
      kafkaLogger.error(`Message failed: ${topic} ${correlationId}`, error);
      const outcome = await this.keep(payload, correlationId, error);
      this.record(topic, outcome, error);
    }
  }

  private parse(text: string): { body?: unknown; error?: unknown } {
    try {
      return { body: JSON.parse(text) };
    } catch (error) {
      return { error };
    }
  }

  private correlationIdOf(body: unknown): string {
    const correlationId = (body as { correlation_id?: unknown } | null | undefined)?.correlation_id;

    return typeof correlationId === 'string' && correlationId ? correlationId : '-';
  }

  // The event goes unchanged, so a replay publishes exactly what its producer sent.
  private async keep(payload: EachMessagePayload, correlationId: string, error: unknown): Promise<ConsumedEventOutcome> {
    const { topic, partition, message } = payload;

    if (!this.deadLetterTopic) {
      kafkaLogger.error(`Message dropped: ${topic} ${correlationId} (no dead-letter topic)`);
      return 'dropped';
    }

    const headers: IHeaders = {
      ...message.headers,
      [DEAD_LETTER_HEADERS.topic]: topic,
      [DEAD_LETTER_HEADERS.partition]: String(partition),
      [DEAD_LETTER_HEADERS.offset]: message.offset,
      [DEAD_LETTER_HEADERS.errorType]: this.errorType(error),
      [DEAD_LETTER_HEADERS.failedAt]: new Date().toISOString(),
    };

    try {
      await this.writeDeadLetter(this.deadLetterTopic, { key: message.key, value: message.value, headers });
    } catch (writeError) {
      kafkaLogger.error(`Message dropped: ${topic} ${correlationId} (could not write to ${this.deadLetterTopic})`, writeError);
      return 'dropped';
    }

    kafkaLogger.warn(`Message dead-lettered: ${topic} ${correlationId} to ${this.deadLetterTopic}`);
    return 'dead_lettered';
  }

  // The class, never the message: a handler's message can name a customer, and the span status isn't masked.
  private errorType(error: unknown): string {
    return error instanceof Error ? error.constructor.name : '_OTHER';
  }

  private record(topic: string, outcome: ConsumedEventOutcome, error?: unknown): void {
    ConsumedMessageProcessor.eventsCounter ??= metrics.getMeter(TELEMETRY_SCOPE).createCounter(EVENTS_CONSUMED_METRIC, {
      description: 'Events consumed, by the outcome of their handler',
      unit: '{event}',
    });
    ConsumedMessageProcessor.eventsCounter.add(1, { action: topic, outcome });

    const span = trace.getActiveSpan();
    span?.setAttribute(OUTCOME_ATTRIBUTE, outcome);
    if (outcome !== 'ok') {
      span?.setStatus({ code: SpanStatusCode.ERROR });
      span?.setAttribute(ERROR_TYPE_ATTRIBUTE, this.errorType(error));
    }
  }
}

export default ConsumedMessageProcessor;
