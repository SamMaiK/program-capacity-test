import { BeforeApplicationShutdown, Injectable, Logger, OnApplicationBootstrap } from '@nestjs/common';
import { Consumer, EachMessagePayload, Kafka, KafkaJSError, logLevel } from 'kafkajs';
import { requiredEnvironment } from '../config';
import { databaseErrorCode } from '../database/database';
import { ProgramsService } from '../programs/programs.service';
import { parseReconciliationMessage } from './reconciliation-message';

@Injectable()
export class ReconciliationConsumer implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly logger = new Logger(ReconciliationConsumer.name);
  private consumer?: Consumer;

  constructor(private readonly programs: ProgramsService) {}

  async onApplicationBootstrap(): Promise<void> {
    const brokers = requiredEnvironment('KAFKA_BROKERS').split(',').map((broker) => broker.trim()).filter(Boolean);
    if (brokers.length === 0) {
      throw new Error('KAFKA_BROKERS must contain at least one broker address');
    }

    const topic = process.env.KAFKA_TOPIC || 'program-reconciliation';
    const kafka = new Kafka({
      clientId: 'program-capacity',
      brokers,
      logLevel: logLevel.WARN,
      ssl: process.env.KAFKA_TLS !== 'false',
      sasl: {
        mechanism: 'plain',
        username: process.env.KAFKA_USERNAME || 'capacity',
        password: process.env.KAFKA_PASSWORD || requiredEnvironment('KAFKA_APP_PASSWORD'),
      },
    });
    const consumer = kafka.consumer({
      groupId: process.env.KAFKA_GROUP_ID || 'program-capacity',
      allowAutoTopicCreation: false,
    });
    let joined = false;
    let startupError: Error | undefined;
    consumer.on(consumer.events.GROUP_JOIN, () => {
      joined = true;
    });
    consumer.on(consumer.events.CRASH, ({ payload: { error, restart } }) => {
      if (this.consumer !== consumer) {
        startupError = error;
      } else if (!restart) {
        this.logger.error('Kafka consumer stopped and cannot restart', error.stack);
        process.exit(1);
      }
    });
    try {
      await consumer.connect();
      await consumer.subscribe({ topics: [topic], fromBeginning: true });
      await consumer.run({
        autoCommit: false,
        eachMessage: (record) => this.handleMessage(consumer, record),
      });
      if (startupError) {
        throw startupError;
      }
      if (!joined) {
        throw new Error('Kafka consumer did not join its group');
      }
      this.consumer = consumer;
    } catch (error) {
      await consumer.disconnect();
      throw error;
    }
  }

  private async handleMessage(consumer: Consumer, { topic, partition, message }: EachMessagePayload): Promise<void> {
    const position = { topic, partition, offset: message.offset };
    const snapshot = parseReconciliationMessage(message.value);
    try {
      if (!snapshot || !message.key?.equals(Buffer.from(snapshot.programId))) {
        if (await this.programs.rejectInvalidReconciliation(position)) {
          this.logger.warn({ event: 'reconciliation_rejected', reason: 'invalid_message', ...position });
        }
      } else {
        const result = await this.programs.applyReconciliation(snapshot, position);
        if (result) {
          this.logger.warn({
            event: 'reconciliation_rejected',
            reason: result.reason,
            programId: snapshot.programId,
            snapshotVersion: snapshot.snapshotVersion,
            invoiceIds: result.invoiceIds,
            ...position,
          });
        }
      }
    } catch (error) {
      throw new KafkaJSError(
        `Could not handle reconciliation in PostgreSQL (${databaseErrorCode(error) ?? 'unknown'})`,
        { retriable: true },
      );
    }
    await consumer.commitOffsets([
      { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
    ]);
  }

  async beforeApplicationShutdown(): Promise<void> {
    const consumer = this.consumer;
    this.consumer = undefined;
    await consumer?.disconnect();
  }
}
