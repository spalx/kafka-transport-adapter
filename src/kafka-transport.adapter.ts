import { CorrelatedMessage, TransportAdapter, transportService } from '@spalx/transport-pkg';
import { IAppPkg, AppRunPriority } from '@spalx/app-life-cycle-pkg';
import { serviceDiscoveryService, ServiceDTO } from '@spalx/service-discovery-pkg';

import KafkaService from './services/kafka.service';
import { KafkaTransportAdapterOptions } from './kafka-transport-adapter-options';

class KafkaTransportAdapter extends TransportAdapter implements IAppPkg {
  private kafkaService: KafkaService | null = null;
  private clientId: string = '';
  private options: KafkaTransportAdapterOptions;

  constructor(clientId: string, options: KafkaTransportAdapterOptions = {}) {
    super();

    this.clientId = clientId;
    this.options = options;
  }

  async init(): Promise<void> {
    const kafkaService: ServiceDTO = await serviceDiscoveryService.getService('kafka');

    this.kafkaService = new KafkaService(
      `${kafkaService.host}:${kafkaService.port}`,
      this.clientId,
      this.options.sasl,
      this.options.deadLetterTopic
    );

    const actionsToProduce: string[] = transportService.getBroadcastableActions();
    const actionsToConsume: Record<string, (req: CorrelatedMessage) => Promise<void>> = transportService.getSubscribedBroadcastableActions();

    const allActions = Array.from(
      new Set([
        ...actionsToProduce,
        ...Object.keys(actionsToConsume)
      ])
    );

    const createTopics = allActions.map(action => ({
      topic: action,
      numPartitions: 1,
      replicationFactor: 1
    }));

    await this.kafkaService.createTopics(createTopics);

    for (const action in actionsToConsume) {
      this.kafkaService.subscribe({
        [action]: async (message: object) => {
          await actionsToConsume[action](CorrelatedMessage.fromObject(message));
        }
      });
    }

    await this.kafkaService.connectProducer();
    await this.kafkaService.runConsumer();
  }

  async shutdown(): Promise<void> {
    await this.kafkaService?.disconnectConsumer();
    await this.kafkaService?.disconnectProducer();
  }

  getPriority(): number {
    return AppRunPriority.Lowest;
  }

  getName(): string {
    return 'kafka-transport-adapter';
  }

  getDependencies(): IAppPkg[] {
    return [
      transportService,
      serviceDiscoveryService
    ];
  }

  async broadcast(req: CorrelatedMessage): Promise<void> {
    await this.kafkaService?.sendMessage(req.action, req);
  }
}

export default KafkaTransportAdapter;
