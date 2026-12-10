import { after, afterEach, before, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { context, metrics, SpanStatusCode, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider, type ReadableSpan } from '@opentelemetry/sdk-trace';
import { MeterProvider, MetricReader } from '@opentelemetry/sdk-metrics';
import Transport from 'winston-transport';
import type { EachMessagePayload, Message } from 'kafkajs';
import { kafkaLogger } from '@spalx/common-loggers-pkg';

class CollectingReader extends MetricReader {
  protected async onForceFlush(): Promise<void> {}
  protected async onShutdown(): Promise<void> {}
}

class CapturingTransport extends Transport {
  lines: string[] = [];

  log(info: { message: unknown }, next: () => void): void {
    this.lines.push(String(info.message));
    next();
  }
}

// The kafkajs instrumentation runs eachMessage inside a `process <topic>` span; the tests stand in for it.
const exporter = new InMemorySpanExporter();
trace.setGlobalTracerProvider(new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] }));
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
const reader = new CollectingReader();
metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
const tracer = trace.getTracer('test');
const capture = new CapturingTransport();

const TOPIC = 'orders.did_ship';
const DEAD_LETTER_TOPIC = 'consumer.dead-letter';
const BODY = { id: 'message-1', correlation_id: 'correlation-1', action: TOPIC, transport: 'kafka', data: { email: 'someone@example.com' } };

type Processor = InstanceType<typeof import('../dist/src/services/consumed-message-processor.js').default>;
type ProcessorClass = typeof import('../dist/src/services/consumed-message-processor.js').default;

interface WrittenDeadLetter {
  topic: string;
  message: Message;
}

class QueryFailedError extends Error {}

function payload(value: string | null, offset = '7'): EachMessagePayload {
  return {
    topic: TOPIC,
    partition: 0,
    message: {
      key: Buffer.from('key-1'),
      value: value === null ? null : Buffer.from(value),
      headers: { traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01' },
      offset,
      timestamp: '0',
      attributes: 0,
      size: 0,
    },
    heartbeat: async () => undefined,
    pause: () => () => undefined,
  } as EachMessagePayload;
}

async function processInSpan(processor: Processor, message: EachMessagePayload, handler: (body: object) => Promise<void>): Promise<ReadableSpan> {
  await tracer.startActiveSpan(`process ${TOPIC}`, async span => {
    await processor.process(message, handler);
    span.end();
  });
  const span = exporter.getFinishedSpans().find(found => found.name === `process ${TOPIC}`);
  assert.ok(span, 'the process span was not ended');

  return span;
}

// Each data point of transport.events.consumed, as "<action> <outcome>" => count.
async function countedEvents(): Promise<Map<string, number>> {
  const { resourceMetrics } = await reader.collect();
  const counted = new Map<string, number>();
  for (const scope of resourceMetrics.scopeMetrics) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== 'transport.events.consumed') {
        continue;
      }
      assert.equal(scope.scope.name, '@spalx/kafka-transport-adapter');
      for (const point of metric.dataPoints) {
        assert.deepEqual(Object.keys(point.attributes).sort(), ['action', 'outcome']);
        counted.set(`${point.attributes['action']} ${point.attributes['outcome']}`, point.value as number);
      }
    }
  }

  return counted;
}

describe('ConsumedMessageProcessor', () => {
  let ProcessorClass: ProcessorClass;
  let written: WrittenDeadLetter[];

  before(async () => {
    // The loggers write to logs/ under the working directory.
    process.chdir(mkdtempSync(join(tmpdir(), 'kafka-transport-adapter-')));
    kafkaLogger.add(capture);
    // Imported from ESM, a CommonJS module's exports object is its default.
    ProcessorClass = (await import('../dist/src/services/consumed-message-processor.js')).default.default;
  });

  after(() => {
    kafkaLogger.close();
  });

  beforeEach(() => {
    written = [];
    capture.lines = [];
  });

  afterEach(() => {
    exporter.reset();
  });

  function withDeadLetters(): Processor {
    return new ProcessorClass(DEAD_LETTER_TOPIC, async (topic, message) => {
      written.push({ topic, message });
    });
  }

  it('hands the parsed event to its handler, and records it as ok', async () => {
    const before = await countedEvents();
    const received: object[] = [];

    const span = await processInSpan(withDeadLetters(), payload(JSON.stringify(BODY)), async body => {
      received.push(body);
    });

    assert.deepEqual(received, [BODY]);
    assert.equal(span.attributes['transport.outcome'], 'ok');
    assert.equal(span.status.code, SpanStatusCode.UNSET);
    assert.equal(written.length, 0);
    assert.equal((await countedEvents()).get(`${TOPIC} ok`), (before.get(`${TOPIC} ok`) ?? 0) + 1);
  });

  it('keeps a failed event in the dead-letter topic, unchanged, with where and why it failed', async () => {
    const before = await countedEvents();

    const span = await processInSpan(withDeadLetters(), payload(JSON.stringify(BODY), '42'), async () => {
      throw new QueryFailedError('no customer 0521234567');
    });

    assert.equal(written.length, 1);
    const [{ topic, message }] = written;
    assert.equal(topic, DEAD_LETTER_TOPIC);
    assert.equal(message.value?.toString(), JSON.stringify(BODY));
    assert.equal(message.key?.toString(), 'key-1');
    const headers = message.headers ?? {};
    assert.equal(String(headers['traceparent']), '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01');
    assert.equal(String(headers['dead-letter-topic']), TOPIC);
    assert.equal(String(headers['dead-letter-partition']), '0');
    assert.equal(String(headers['dead-letter-offset']), '42');
    assert.equal(String(headers['dead-letter-error-type']), 'QueryFailedError');
    assert.ok(!Number.isNaN(Date.parse(String(headers['dead-letter-failed-at']))));
    assert.ok(!JSON.stringify(headers).includes('0521234567'));

    assert.equal(span.status.code, SpanStatusCode.ERROR);
    assert.equal(span.status.message, undefined);
    assert.equal(span.attributes['error.type'], 'QueryFailedError');
    assert.equal(span.attributes['transport.outcome'], 'dead_lettered');
    assert.equal((await countedEvents()).get(`${TOPIC} dead_lettered`), (before.get(`${TOPIC} dead_lettered`) ?? 0) + 1);
  });

  it('dead-letters an event that is not JSON without calling its handler', async () => {
    let called = false;

    const span = await processInSpan(withDeadLetters(), payload('not json'), async () => {
      called = true;
    });

    assert.equal(called, false);
    assert.equal(written.length, 1);
    assert.equal(written[0].message.value?.toString(), 'not json');
    assert.equal(String(written[0].message.headers?.['dead-letter-error-type']), 'SyntaxError');
    assert.equal(span.attributes['transport.outcome'], 'dead_lettered');
  });

  it('drops a failed event when there is no dead-letter topic, without throwing', async () => {
    const before = await countedEvents();
    const processor = new ProcessorClass(undefined, async (topic, message) => {
      written.push({ topic, message });
    });

    const span = await processInSpan(processor, payload(JSON.stringify(BODY)), async () => {
      throw new Error('broken');
    });

    assert.equal(written.length, 0);
    assert.equal(span.status.code, SpanStatusCode.ERROR);
    assert.equal(span.attributes['transport.outcome'], 'dropped');
    assert.equal((await countedEvents()).get(`${TOPIC} dropped`), (before.get(`${TOPIC} dropped`) ?? 0) + 1);
  });

  it('drops a failed event when the dead-letter topic refuses it, without throwing', async () => {
    const processor = new ProcessorClass(DEAD_LETTER_TOPIC, async () => {
      throw new Error('Topic authorization failed');
    });

    const span = await processInSpan(processor, payload(JSON.stringify(BODY)), async () => {
      throw new Error('broken');
    });

    assert.equal(span.attributes['transport.outcome'], 'dropped');
    assert.ok(capture.lines.some(line => line.startsWith(`Message dropped: ${TOPIC} correlation-1`)), capture.lines.join('\n'));
  });

  it('logs the topic, correlation id and size, never the body', async () => {
    const value = JSON.stringify(BODY);

    await processInSpan(withDeadLetters(), payload(value), async () => {
      throw new Error('broken');
    });

    assert.ok(capture.lines.includes(`Message received: ${TOPIC} correlation-1 (${Buffer.byteLength(value)} bytes)`), capture.lines.join('\n'));
    assert.ok(capture.lines.some(line => line.startsWith(`Message dead-lettered: ${TOPIC} correlation-1 to ${DEAD_LETTER_TOPIC}`)), capture.lines.join('\n'));
    assert.ok(capture.lines.every(line => !line.includes('someone@example.com')), capture.lines.join('\n'));
  });
});
