import type { Message } from '@aws-sdk/client-sqs';

import type { SqsAckRef } from './sqs.ack';
import { SqsArgumentsHost } from './sqs.arguments-host';
import { SqsMessageValidationException } from './sqs.exceptions';

export class SqsExecutionContext {
  constructor(
    public readonly message: Message,
    public readonly queueName: string,
    public readonly queueUrl: string,
    private readonly ackRef?: SqsAckRef,
  ) {}

  getPayload<T = unknown>(): T {
    if (!this.message.Body || this.message.Body.trim() === '') {
      throw new SqsMessageValidationException('SQS message body is empty or missing');
    }
    try {
      return JSON.parse(this.message.Body) as T;
    } catch {
      const preview = this.message.Body.slice(0, 100);
      const suffix = this.message.Body.length > 100 ? '…' : '';
      throw new SqsMessageValidationException(
        `SQS message body is not valid JSON: "${preview}${suffix}"`,
      );
    }
  }

  getMessageAttributes(): Record<string, string> {
    const attrs = this.message.MessageAttributes ?? {};
    return Object.fromEntries(
      Object.entries(attrs)
        .filter(([, v]) => v.StringValue !== undefined)
        .map(([k, v]) => [k, v.StringValue!]),
    );
  }

  getAttributes(): Record<string, string> {
    return { ...(this.message.Attributes ?? {}) } as Record<string, string>;
  }

  getAck(): SqsAckRef | undefined {
    return this.ackRef;
  }

  toArgumentsHost(): SqsArgumentsHost {
    return new SqsArgumentsHost(this);
  }
}
