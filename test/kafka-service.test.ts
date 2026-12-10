import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import Transport from 'winston-transport';
import { kafkaLogger } from '@spalx/common-loggers-pkg';

class CapturingTransport extends Transport {
  lines: string[] = [];

  log(info: { message: unknown }, next: () => void): void {
    this.lines.push(String(info.message));
    next();
  }
}

interface SentRecord {
  topic: string;
  messages: { value: string }[];
}

describe('KafkaService sending', () => {
  const capture = new CapturingTransport();

  before(() => {
    process.chdir(mkdtempSync(join(tmpdir(), 'kafka-transport-adapter-')));
    kafkaLogger.add(capture);
  });

  after(() => {
    kafkaLogger.close();
  });

  it('logs the topic, correlation id and size of a sent event, never its body', async () => {
    // Imported from ESM, a CommonJS module's exports object is its default.
    const KafkaService = (await import('../dist/src/services/kafka.service.js')).default.default;
    // The client connects only when asked, so no broker is needed to build it.
    const service = new KafkaService('127.0.0.1:1', 'test-client');
    const sent: SentRecord[] = [];
    (service as unknown as { producer: { send: (record: SentRecord) => Promise<void> } }).producer = {
      send: async record => {
        sent.push(record);
      },
    };
    const event = { id: 'message-1', correlation_id: 'correlation-1', action: 'orders.did_ship', transport: 'kafka', data: { email: 'someone@example.com' } };

    await service.sendMessage('orders.did_ship', event);

    assert.equal(sent[0].messages[0].value, JSON.stringify(event));
    assert.ok(
      capture.lines.includes(`Message sent: orders.did_ship correlation-1 (${Buffer.byteLength(JSON.stringify(event))} bytes)`),
      capture.lines.join('\n')
    );
    assert.ok(capture.lines.every(line => !line.includes('someone@example.com')), capture.lines.join('\n'));
  });
});
