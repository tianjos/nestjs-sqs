import { type DynamicModule, Logger, Module, type Provider, type Type } from '@nestjs/common';

import { SqsCoreModule } from './sqs-core.module';
import { SQS_FEATURE_INITIALIZER, SQS_FEATURE_QUEUES, SQS_REGISTRY } from './sqs.constants';
import type {
  SqsFeatureInput,
  SqsQueue as SqsQueueInterface,
  SqsQueueOptions,
  SqsRootAsyncOptions,
  SqsRootOptions,
} from './sqs.interfaces';
import { SqsRegistry } from './sqs.registry';

function isConfigClass(input: SqsFeatureInput): input is Type<SqsQueueInterface> {
  return typeof input === 'function';
}

function isStaticOptions(input: SqsFeatureInput): input is SqsQueueOptions {
  return typeof input !== 'function';
}

@Module({})
export class SqsModule {
  static forRoot(options: SqsRootOptions): DynamicModule {
    return {
      module: SqsModule,
      imports: [SqsCoreModule.forRoot(options)],
    };
  }

  static forRootAsync(options: SqsRootAsyncOptions): DynamicModule {
    return {
      module: SqsModule,
      imports: [SqsCoreModule.forRootAsync(options)],
    };
  }

  static forFeature(inputs: SqsFeatureInput[]): DynamicModule {
    if (inputs.length === 0) {
      Logger.warn(
        'SqsModule.forFeature() called with an empty array — no queues registered. ' +
          'Did you forget to add queue configurations?',
        'SqsModule',
      );
    }

    const staticQueues = inputs.filter(isStaticOptions);
    const configClasses = inputs.filter(isConfigClass);

    const initializerProvider: Provider = {
      provide: SQS_FEATURE_INITIALIZER,
      // SQS_REGISTRY is exported by SqsCoreModule (a different class from SqsModule).
      // Global exports from a different module class are not subject to the same-module
      // boundary restriction, so the token resolves correctly here.
      useFactory: (registry: SqsRegistry, ...instances: SqsQueueInterface[]) => {
        staticQueues.forEach((q) => registry.addQueue(q));
        instances.forEach((instance) => {
          if (!instance.name) {
            throw new Error(`[SqsQueue] ${instance.constructor.name}: name cannot be empty`);
          }
          if (!instance.queueUrl) {
            throw new Error(`[SqsQueue] ${instance.constructor.name}: queueUrl cannot be empty`);
          }
          registry.addQueue({
            name: instance.name,
            queueUrl: instance.queueUrl,
            batchSize: instance.batchSize,
            visibilityTimeout: instance.visibilityTimeout,
            waitTimeSeconds: instance.waitTimeSeconds,
            concurrency: instance.concurrency,
          });
        });
      },
      inject: [SQS_REGISTRY, ...configClasses],
    };

    return {
      module: SqsModule,
      providers: [
        ...configClasses,
        { provide: SQS_FEATURE_QUEUES, useValue: staticQueues },
        initializerProvider,
      ],
      exports: [...configClasses, SQS_FEATURE_QUEUES],
    };
  }
}
