import {
  Kafka,
  Producer,
  Consumer,
  Admin,
  logLevel,
  LogEntry,
  SASLOptions,
} from 'kafkajs';
import { logger, kafkaLogger } from '@spalx/common-loggers-pkg';

import ConsumedMessageProcessor from './consumed-message-processor';
import { TopicHandler } from '../interfaces/consumed-message.interface';

class KafkaService {
  private topicHandlers: Record<string, TopicHandler> = {};
  private isProducerConnected: boolean = false;
  private isConsumerConnected: boolean = false;
  private isConsumerJoined: boolean = false;

  private producer: Producer;
  private consumer: Consumer;
  private admin: Admin;
  private processor: ConsumedMessageProcessor;

  constructor(broker: string, clientId: string, sasl?: SASLOptions, deadLetterTopic?: string) {
    const kafka = new Kafka({
      clientId,
      brokers: [broker],
      logLevel: logLevel.ERROR,
      logCreator: this.createLogger(),
      ...(sasl ? { sasl } : {}),
    });
    this.producer = kafka.producer();
    this.consumer = kafka.consumer({ groupId: `${clientId}-group` });
    this.admin = kafka.admin();
    this.processor = new ConsumedMessageProcessor(deadLetterTopic, async (topic, message) => {
      await this.producer.send({ topic, messages: [message] });
    });

    const { GROUP_JOIN } = this.consumer.events;
    this.consumer.on(GROUP_JOIN, () => {
      logger.info('Kafka consumer joined');
      this.isConsumerJoined = true;
    });
  }

  async createTopics(topics: { topic: string; numPartitions: number; replicationFactor: number; }[]): Promise<void> {
    await this.admin.connect();

    const existingTopics = await this.admin.listTopics();

    const newTopics = topics.filter(
      ({ topic }) => !existingTopics.includes(topic)
    );

    if (newTopics.length > 0) {
      await this.admin.createTopics({
        topics: newTopics,
      });
    }

    await this.admin.disconnect();
  }

  async connectProducer(): Promise<void> {
    if (this.isProducerConnected) {
      return;
    }

    try {
      await this.producer.connect();
      this.isProducerConnected = true;
      logger.info('Producer connected to Kafka');
    } catch (error) {
      logger.error('Error initializing Kafka Producer:', error);
    }
  }

  async sendMessage(topic: string, message: object): Promise<void> {
    const value = JSON.stringify(message);
    await this.producer.send({
      topic,
      messages: [{ value }],
    });

    // Bodies can carry personal data, so only what identifies the event is logged.
    const correlationId = (message as { correlation_id?: unknown }).correlation_id;
    kafkaLogger.info(`Message sent: ${topic} ${typeof correlationId === 'string' ? correlationId : '-'} (${Buffer.byteLength(value)} bytes)`);
  }

  async disconnectProducer(): Promise<void> {
    if (!this.isProducerConnected) {
      return;
    }

    await this.producer.disconnect();
    logger.info('Kafka producer disconnected');
  }

  async connectConsumer(): Promise<void> {
    if (this.isConsumerConnected) {
      return;
    }

    try {
      await this.consumer.connect();
      this.isConsumerConnected = true;
      logger.info('Consumer connected to Kafka');
    } catch (error) {
      logger.error('Error initializing Kafka Consumer:', error);
    }
  }

  subscribe(topics: Record<string, TopicHandler>): void {
    Object.assign(this.topicHandlers, topics);
  }

  async runConsumer(): Promise<void> {
    if (!Object.keys(this.topicHandlers).length) {
      return;
    }

    await this.connectConsumer();
    const topicsKeys = Object.keys(this.topicHandlers);

    await this.consumer.subscribe({ topics: topicsKeys, fromBeginning: false });
    logger.info('Subscribed to Kafka topics: ' + topicsKeys.join(', '));

    await this.consumer.run({
      eachMessage: async (payload) => {
        const handler = this.topicHandlers[payload.topic];
        if (!handler) {
          kafkaLogger.warn(`No handler defined for topic: ${payload.topic}`);
          return;
        }

        await this.processor.process(payload, handler);
      },
    });
  }

  async disconnectConsumer(): Promise<void> {
    if (!this.isConsumerConnected || !this.isConsumerJoined) {
      return;
    }

    await this.consumer.disconnect();
    logger.info('Kafka consumer disconnected');
  }

  private createLogger() {
    const kafkaLogLevelMap: Record<logLevel, string> = {
      [logLevel.ERROR]: 'error',
      [logLevel.WARN]: 'warn',
      [logLevel.INFO]: 'info',
      [logLevel.DEBUG]: 'debug',
      [logLevel.NOTHING]: '',
    };

    return (entryLevel: logLevel) =>
      ({ namespace, level, label, log }: LogEntry) => {
        const { message, ...extra } = log;

        // Map Kafka log levels to Winston and log the message
        logger.log({
          level: kafkaLogLevelMap[level] || 'info',
          message: `[${namespace}] ${label}: ${message}`,
          ...extra, // Include additional log details
        });
      };
  }
}

export default KafkaService;
