import { EventEmitter } from 'events';

import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  type SQSClient,
} from '@aws-sdk/client-sqs';

export interface SqsAckEvent {
  messageId: string;
  queueName: string;
  queueUrl: string;
}

export interface SqsAckDuplicateEvent {
  messageId: string;
  queueName: string;
  queueUrl: string;
  method: 'ack' | 'nack';
}

export class SqsAckRef extends EventEmitter {
  private handled = false;
  private _nacked = false;
  private _failed = false;

  constructor(
    private readonly client: SQSClient,
    private readonly queueUrl: string,
    private readonly receiptHandle: string,
    private readonly messageId: string,
    private readonly queueName: string,
  ) {
    super();
  }

  /** Explicitly delete the message from the queue. No-op with "duplicate-ack" event if already handled. */
  async ack(): Promise<void> {
    if (this.handled) {
      this.emit('duplicate-ack', {
        messageId: this.messageId,
        queueName: this.queueName,
        queueUrl: this.queueUrl,
        method: 'ack',
      } satisfies SqsAckDuplicateEvent);
      return;
    }
    await this.client.send(
      new DeleteMessageCommand({ QueueUrl: this.queueUrl, ReceiptHandle: this.receiptHandle }),
    );
    this.handled = true;
    this.emit('ack', {
      messageId: this.messageId,
      queueName: this.queueName,
      queueUrl: this.queueUrl,
    } satisfies SqsAckEvent);
  }

  /** Reset visibility to 0 — message becomes immediately available for redelivery. No-op with "duplicate-ack" event if already handled. */
  async nack(): Promise<void> {
    if (this.handled) {
      this.emit('duplicate-ack', {
        messageId: this.messageId,
        queueName: this.queueName,
        queueUrl: this.queueUrl,
        method: 'nack',
      } satisfies SqsAckDuplicateEvent);
      return;
    }
    await this.client.send(
      new ChangeMessageVisibilityCommand({
        QueueUrl: this.queueUrl,
        ReceiptHandle: this.receiptHandle,
        VisibilityTimeout: 0,
      }),
    );
    this.handled = true;
    this._nacked = true;
    this.emit('nack', {
      messageId: this.messageId,
      queueName: this.queueName,
      queueUrl: this.queueUrl,
    } satisfies SqsAckEvent);
  }

  /** Mark the message as failed — prevents auto-ack in fan-out without re-throwing. */
  markFailed(): void {
    this._failed = true;
  }

  get isHandled(): boolean {
    return this.handled;
  }

  get isNacked(): boolean {
    return this._nacked;
  }

  get isFailed(): boolean {
    return this._failed;
  }
}
