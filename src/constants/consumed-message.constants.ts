export const TELEMETRY_SCOPE = '@spalx/kafka-transport-adapter';
export const EVENTS_CONSUMED_METRIC = 'transport.events.consumed';
export const OUTCOME_ATTRIBUTE = 'transport.outcome';
export const ERROR_TYPE_ATTRIBUTE = 'error.type';

export const DEAD_LETTER_HEADERS = {
  topic: 'dead-letter-topic',
  partition: 'dead-letter-partition',
  offset: 'dead-letter-offset',
  errorType: 'dead-letter-error-type',
  failedAt: 'dead-letter-failed-at',
} as const;
