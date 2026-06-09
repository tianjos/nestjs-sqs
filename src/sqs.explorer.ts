import { Injectable, Logger, OnModuleInit, type PipeTransform, type Type } from '@nestjs/common';
import { DiscoveryService, MetadataScanner } from '@nestjs/core';

import type { SqsHandlerType } from './sqs.interfaces';
import { SqsManager } from './sqs.manager';
import { SqsMetadataAccessor } from './sqs.metadata-accessor';

interface DiscoveredHandler {
  queueName: string;
  targetName: string;
  methodName: string | symbol;
  handlerType: 'single' | 'batch';
}

@Injectable()
export class SqsExplorer implements OnModuleInit {
  private readonly logger = new Logger(SqsExplorer.name);
  private readonly registeredHandlers: DiscoveredHandler[] = [];

  constructor(
    private readonly discovery: DiscoveryService,
    private readonly scanner: MetadataScanner,
    private readonly manager: SqsManager,
    private readonly metadataAccessor: SqsMetadataAccessor,
  ) {}

  onModuleInit(): void {
    const registeredQueues = new Map<string, SqsHandlerType>();

    for (const wrapper of this.discovery.getProviders()) {
      const { instance } = wrapper;
      if (!instance || typeof instance !== 'object') continue;
      const proto = Object.getPrototypeOf(instance) as object;
      for (const methodName of this.scanner.getAllMethodNames(proto)) {
        // eslint-disable-next-line security/detect-object-injection -- methodName is sourced from getAllMethodNames, not user input
        const method = (proto as Record<string, unknown>)[methodName];
        if (typeof method !== 'function') continue;

        const handlerMeta = this.metadataAccessor.getHandlerMetadata(method as object);
        if (handlerMeta) {
          this.assertNoConflict(registeredQueues, handlerMeta.queueName, 'single');

          if (this.metadataAccessor.isRequestScoped(wrapper)) {
            this.logger.warn(
              {
                message: 'Request-scoped handler detected — singleton instance will be used',
                handler: String(wrapper.name),
                queue: handlerMeta.queueName,
                note: 'Avoid injecting REQUEST-scoped dependencies into SQS handlers',
              },
              SqsExplorer.name,
            );
          }

          const rawParamsMeta = this.metadataAccessor.getParamMetadata(proto, methodName);
          const paramTypes = this.metadataAccessor.getParamTypes(proto, methodName);
          const paramsMeta = rawParamsMeta.map((meta) => ({
            ...meta,
            inferredType: paramTypes[meta.index],
          }));
          const filters = this.metadataAccessor.getFiltersMetadata(method as object);
          const extraPipes = this.metadataAccessor.getPipesMetadata(method as object);
          const allPipes = [...handlerMeta.pipes, ...extraPipes];

          this.manager.register({
            queueName: handlerMeta.queueName,
            target: instance,
            methodName,
            pipes: allPipes,
            paramsMeta,
            filters,
            handlerType: 'single',
          });

          this.logger.debug(
            {
              message: 'SQS handler mapped',
              queue: handlerMeta.queueName,
              handler: `${String(wrapper.name)}.${String(methodName)}`,
              handlerType: 'single',
              pipes: this.serializePipes(allPipes),
            },
            SqsExplorer.name,
          );

          this.registeredHandlers.push({
            queueName: handlerMeta.queueName,
            targetName: String(wrapper.name),
            methodName,
            handlerType: 'single',
          });

          continue;
        }

        const batchMeta = this.metadataAccessor.getBatchHandlerMetadata(method as object);
        if (batchMeta) {
          this.assertNoConflict(registeredQueues, batchMeta.queueName, 'batch');

          const paramsMeta = this.metadataAccessor.getBatchParamMetadata(proto, methodName);
          const filters = this.metadataAccessor.getFiltersMetadata(method as object);
          const extraPipes = this.metadataAccessor.getPipesMetadata(method as object);
          const allPipes = [...batchMeta.pipes, ...extraPipes];

          this.manager.registerBatch({
            queueName: batchMeta.queueName,
            target: instance,
            methodName,
            pipes: allPipes,
            paramsMeta,
            filters,
            handlerType: 'batch',
          });

          this.logger.debug(
            {
              message: 'SQS batch handler mapped',
              queue: batchMeta.queueName,
              handler: `${String(wrapper.name)}.${String(methodName)}`,
              handlerType: 'batch',
              pipes: this.serializePipes(allPipes),
            },
            SqsExplorer.name,
          );

          this.registeredHandlers.push({
            queueName: batchMeta.queueName,
            targetName: String(wrapper.name),
            methodName,
            handlerType: 'batch',
          });
        }
      }
    }

    const handlerCount = this.registeredHandlers.length;
    const queueCount = new Set(this.registeredHandlers.map((h) => h.queueName)).size;
    this.logger.debug(
      {
        message: 'SQS transport initialized',
        handlers: handlerCount,
        queues: queueCount,
        summary: this.registeredHandlers.map((h) => ({
          queue: h.queueName,
          handler: `${h.targetName}.${String(h.methodName)}`,
          handlerType: h.handlerType,
        })),
      },
      SqsExplorer.name,
    );
  }

  private serializePipes(pipes: Array<Type<PipeTransform> | PipeTransform>): string[] {
    return pipes.map((p) =>
      typeof p === 'function'
        ? ((p as { name?: string }).name ?? 'anonymous')
        : ((p.constructor as { name?: string } | undefined)?.name ?? 'anonymous'),
    );
  }

  private assertNoConflict(
    map: Map<string, SqsHandlerType>,
    queueName: string,
    type: SqsHandlerType,
  ): void {
    const existing = map.get(queueName);
    if (existing !== undefined && (type === 'batch' || existing === 'batch')) {
      throw new Error(
        `Queue "${queueName}" has both @SqsHandler and @SqsHandlerBatch registered. ` +
          `A queue can only have one handler type.`,
      );
    }
    map.set(queueName, type);
  }
}
