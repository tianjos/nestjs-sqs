import { SendMessageBatchCommand, SendMessageCommand } from '@aws-sdk/client-sqs';
import { Inject, Injectable, Optional } from '@nestjs/common';
import { ClsService } from 'nestjs-cls';

import { SQS_CLS_SERVICE, SQS_CORRELATION_ID_ATTRIBUTE } from './sqs.constants';
import { SqsQueueNotFoundException } from './sqs.exceptions';
import type { SqsMessageOptions } from './sqs.interfaces';
import { SqsRegistry } from './sqs.registry';

@Injectable()
export class SqsProducer {
  constructor(
    private readonly registry: SqsRegistry,
    @Optional()
    @Inject(SQS_CLS_SERVICE)
    private readonly cls: ClsService | null = null,
  ) {}

  async send<T>(queueName: string, payload: T, options?: SqsMessageOptions): Promise<void> {
    const queue = this.resolveQueue(queueName, 'SqsProducer.send');
    const attrs = this.buildMessageAttributes(options?.messageAttributes);

    await this.registry.getClient().send(
      new SendMessageCommand({
        QueueUrl: queue.queueUrl,
        MessageBody: this.serialize(payload),
        MessageAttributes: Object.keys(attrs).length > 0 ? attrs : undefined,
        DelaySeconds: options?.delaySeconds,
        MessageGroupId: options?.messageGroupId,
        MessageDeduplicationId: options?.messageDeduplicationId,
      }),
    );
  }

  async sendBatch<T>(
    queueName: string,
    messages: Array<{ payload: T; options?: SqsMessageOptions }>,
  ): Promise<void> {
    if (messages.length > 10) {
      throw new Error(
        `SqsProducer.sendBatch: maximum 10 messages per batch (received ${messages.length}). ` +
          `Split into chunks of 10.`,
      );
    }

    const queue = this.resolveQueue(queueName, 'SqsProducer.sendBatch');

    await this.registry.getClient().send(
      new SendMessageBatchCommand({
        QueueUrl: queue.queueUrl,
        Entries: messages.map((msg, i) => {
          const attrs = this.buildMessageAttributes(msg.options?.messageAttributes);
          return {
            Id: String(i),
            MessageBody: this.serialize(msg.payload),
            MessageAttributes: Object.keys(attrs).length > 0 ? attrs : undefined,
            DelaySeconds: msg.options?.delaySeconds,
            MessageGroupId: msg.options?.messageGroupId,
            MessageDeduplicationId: msg.options?.messageDeduplicationId,
          };
        }),
      }),
    );
  }

  private buildMessageAttributes(
    custom?: Record<string, { DataType: string; StringValue: string }>,
  ): Record<string, { DataType: string; StringValue: string }> {
    const attrs: Record<string, { DataType: string; StringValue: string }> = { ...custom };

    // eslint-disable-next-line security/detect-object-injection -- constant, not user-controlled input
    if (this.cls && !attrs[SQS_CORRELATION_ID_ATTRIBUTE]) {
      const requestId = this.cls.get<string>('requestId');
      if (requestId) {
        // eslint-disable-next-line security/detect-object-injection -- constant, not user-controlled input
        attrs[SQS_CORRELATION_ID_ATTRIBUTE] = { DataType: 'String', StringValue: requestId };
      }
    }

    return attrs;
  }

  private serialize(payload: unknown): string {
    try {
      return JSON.stringify(payload);
    } catch (err) {
      throw new Error(
        `SqsProducer: payload is not serializable. ` +
          `Ensure the payload contains no circular references, BigInt, or undefined values. ` +
          `Original error: ${(err as Error).message}`,
      );
    }
  }

  private resolveQueue(queueName: string, caller: string) {
    const queue = this.registry.getQueue(queueName);
    if (!queue) {
      throw new SqsQueueNotFoundException(queueName, caller);
    }
    return queue;
  }
}
