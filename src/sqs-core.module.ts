import { type DynamicModule, Module, type Provider } from '@nestjs/common';
import { DiscoveryModule, ModuleRef } from '@nestjs/core';
import { ClsService } from 'nestjs-cls';

import { SQS_CLS_SERVICE, SQS_OBSERVABILITY_SERVICE, SQS_REGISTRY } from './sqs.constants';
import { SqsExceptionHandler } from './sqs.exception-handler';
import { SqsExplorer } from './sqs.explorer';
import { SqsHealthIndicator } from './sqs.health';
import type { SqsRootAsyncOptions, SqsRootOptions } from './sqs.interfaces';
import { SqsManager } from './sqs.manager';
import { SqsMetadataAccessor } from './sqs.metadata-accessor';
import { SqsProducer } from './sqs.producer';
import { SqsRegistry } from './sqs.registry';

const CORE_EXPORTS = [SqsRegistry, SQS_REGISTRY, SqsManager, SqsProducer, SqsHealthIndicator];

function buildCoreProviders(
  registryProvider: Provider,
  options: SqsRootOptions | null,
): Provider[] {
  const clsProvider: Provider = {
    provide: SQS_CLS_SERVICE,
    useFactory: (moduleRef: ModuleRef) => {
      try {
        return moduleRef.get(ClsService, { strict: false });
      } catch {
        return null;
      }
    },
    inject: [ModuleRef],
  };

  const providers: Provider[] = [
    registryProvider,
    { provide: SQS_REGISTRY, useExisting: SqsRegistry },
    SqsMetadataAccessor,
    SqsExceptionHandler,
    SqsManager,
    SqsExplorer,
    SqsProducer,
    SqsHealthIndicator,
    clsProvider,
  ];

  if (options?.observability) {
    providers.push({ provide: SQS_OBSERVABILITY_SERVICE, useClass: options.observability });
  }

  return providers;
}

@Module({})
export class SqsCoreModule {
  static forRoot(options: SqsRootOptions): DynamicModule {
    const registryProvider: Provider = {
      provide: SqsRegistry,
      useFactory: () => {
        const registry = new SqsRegistry();
        registry.init(options);
        return registry;
      },
    };

    return {
      module: SqsCoreModule,
      global: true,
      imports: [DiscoveryModule],
      providers: buildCoreProviders(registryProvider, options),
      exports: CORE_EXPORTS,
    };
  }

  static forRootAsync(options: SqsRootAsyncOptions): DynamicModule {
    const registryProvider: Provider = {
      provide: SqsRegistry,
      inject: (options.inject ?? []) as never[],
      useFactory: async (...args: unknown[]) => {
        const rootOptions = await options.useFactory(...args);
        const registry = new SqsRegistry();
        registry.init(rootOptions);
        return registry;
      },
    };

    return {
      module: SqsCoreModule,
      global: true,
      imports: [...(options.imports ?? []), DiscoveryModule],
      providers: buildCoreProviders(registryProvider, null),
      exports: CORE_EXPORTS,
    };
  }
}
