import type { SQSClientConfig } from '@aws-sdk/client-sqs';
import { SQSClient } from '@aws-sdk/client-sqs';
import { Injectable, Logger } from '@nestjs/common';

import type { SqsQueueOptions, SqsRootOptions } from './sqs.interfaces';

@Injectable()
export class SqsRegistry {
  private readonly logger = new Logger(SqsRegistry.name);
  private client!: SQSClient;
  private defaults!: SqsRootOptions;
  private readonly queues = new Map<string, SqsQueueOptions>();

  init(root: SqsRootOptions): void {
    if (root.credentials) {
      if (!root.credentials.accessKeyId || !root.credentials.secretAccessKey) {
        throw new Error(
          'SqsModule: credentials.accessKeyId and credentials.secretAccessKey are both required when credentials is provided.',
        );
      }
    }

    if (root.endpoint) {
      try {
        new URL(root.endpoint);
      } catch {
        throw new Error(
          `SqsModule: invalid endpoint "${root.endpoint}". Must be a valid URL (e.g. "http://localhost:4566").`,
        );
      }
    }

    const clientConfig: SQSClientConfig = { region: root.region };

    if (root.credentials) {
      clientConfig.credentials = {
        accessKeyId: root.credentials.accessKeyId,
        secretAccessKey: root.credentials.secretAccessKey,
        ...(root.credentials.sessionToken ? { sessionToken: root.credentials.sessionToken } : {}),
      };
    }

    if (root.endpoint) {
      clientConfig.endpoint = root.endpoint;
    }

    this.client = new SQSClient(clientConfig);
    this.defaults = root;

    this.logger.debug({
      message: 'SQS client initialized',
      region: root.region,
      endpoint: root.endpoint ?? 'default (AWS)',
      credentialsSource: root.credentials ? 'explicit' : 'provider chain (IAM role / env vars)',
    });
  }

  addQueue(options: SqsQueueOptions): void {
    if (this.queues.has(options.name)) return;
    this.queues.set(options.name, options);
  }

  getQueue(name: string): SqsQueueOptions | undefined {
    return this.queues.get(name);
  }

  getClient(): SQSClient {
    return this.client;
  }

  getDefaults(): SqsRootOptions {
    return this.defaults;
  }
}
