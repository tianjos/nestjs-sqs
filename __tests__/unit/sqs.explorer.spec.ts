jest.mock('sqs-consumer');
jest.mock('@aws-sdk/client-sqs');

import { Injectable, Logger } from '@nestjs/common';
import { DiscoveryModule } from '@nestjs/core';
import { Test } from '@nestjs/testing';

import { SqsAckRef } from '../../src/sqs.ack';
import {
  SQS_ACK_METADATA,
  SQS_BATCH_HANDLER_METADATA,
  SQS_HANDLER_METADATA,
  SQS_MESSAGE_ATTRIBUTES_METADATA,
  SQS_PAYLOAD_METADATA,
} from '../../src/sqs.constants';
import { SqsExceptionHandler } from '../../src/sqs.exception-handler';
import { SqsExplorer } from '../../src/sqs.explorer';
import type {
  RegisterHandlerOptions,
  SqsBatchHandlerMetadata,
  SqsHandlerMetadata,
  SqsParamMetadata,
} from '../../src/sqs.interfaces';
import { SqsManager } from '../../src/sqs.manager';
import { SqsMetadataAccessor } from '../../src/sqs.metadata-accessor';
import { SqsRegistry } from '../../src/sqs.registry';

@Injectable()
class OrdersHandler {
  handle() {}
}

@Injectable()
class NoDecoratorHandler {
  process() {}
}

@Injectable()
class BatchOrdersHandler {
  handleBatch() {}
}

@Injectable()
class AnotherBatchOrdersHandler {
  handleBatch() {}
}

const buildModule = async () => {
  const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
  Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, OrdersHandler.prototype.handle);

  const registry = new SqsRegistry();
  registry.init({ region: 'us-east-1' });
  registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });

  const module = await Test.createTestingModule({
    imports: [DiscoveryModule],
    providers: [
      { provide: SqsRegistry, useValue: registry },
      SqsExceptionHandler,
      SqsMetadataAccessor,
      SqsManager,
      SqsExplorer,
      OrdersHandler,
      NoDecoratorHandler,
    ],
  }).compile();

  return module;
};

describe('SqsExplorer', () => {
  let explorer: SqsExplorer;
  let manager: SqsManager;

  beforeEach(async () => {
    jest.clearAllMocks();
    const module = await buildModule();
    explorer = module.get(SqsExplorer);
    manager = module.get(SqsManager);
    jest.spyOn(manager, 'register').mockImplementation(jest.fn());
  });

  it('calls register for providers decorated with @SqsHandler', () => {
    explorer.onModuleInit();
    expect(manager.register).toHaveBeenCalledWith(expect.objectContaining({ queueName: 'orders' }));
  });

  it('does not call register for providers without @SqsHandler', () => {
    explorer.onModuleInit();
    const calls = (manager.register as jest.Mock).mock.calls as Array<[{ target: object }]>;
    const hasNoDecorator = calls.some((args) => args[0].target instanceof NoDecoratorHandler);
    expect(hasNoDecorator).toBe(false);
  });

  it('collects param metadata and passes it to register', () => {
    const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
    Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, OrdersHandler.prototype, 'handle');

    explorer.onModuleInit();
    expect(manager.register).toHaveBeenCalledWith(
      expect.objectContaining({ paramsMeta: expect.arrayContaining(paramMeta) }),
    );
  });

  it('register is called once per decorated method, not per provider', () => {
    explorer.onModuleInit();
    const callsForOrders = (
      (manager.register as jest.Mock).mock.calls as Array<[{ queueName: string }]>
    ).filter((args) => args[0].queueName === 'orders');
    expect(callsForOrders).toHaveLength(1);
  });

  it('passes an empty filters array when no @UseFilters is set', () => {
    explorer.onModuleInit();
    expect(manager.register).toHaveBeenCalledWith(expect.objectContaining({ filters: [] }));
  });

  describe('@SqsHandlerBatch discovery', () => {
    it('calls registerBatch for providers decorated with @SqsHandlerBatch', async () => {
      const batchMeta: SqsBatchHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_BATCH_HANDLER_METADATA,
        batchMeta,
        BatchOrdersHandler.prototype.handleBatch,
      );

      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1' });
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });

      const mod = await Test.createTestingModule({
        imports: [DiscoveryModule],
        providers: [
          { provide: SqsRegistry, useValue: registry },
          SqsExceptionHandler,
          SqsMetadataAccessor,
          SqsManager,
          SqsExplorer,
          BatchOrdersHandler,
        ],
      }).compile();

      const exp = mod.get(SqsExplorer);
      const mgr = mod.get(SqsManager);
      jest.spyOn(mgr, 'registerBatch').mockImplementation(jest.fn());

      exp.onModuleInit();

      expect(mgr.registerBatch).toHaveBeenCalledWith(
        expect.objectContaining({ queueName: 'orders', handlerType: 'batch' }),
      );
    });

    it('@SqsHandler + @SqsHandlerBatch on same queue throws at init', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, OrdersHandler.prototype.handle);
      const batchMeta: SqsBatchHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_BATCH_HANDLER_METADATA,
        batchMeta,
        BatchOrdersHandler.prototype.handleBatch,
      );

      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1' });
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });

      const mod = await Test.createTestingModule({
        imports: [DiscoveryModule],
        providers: [
          { provide: SqsRegistry, useValue: registry },
          SqsExceptionHandler,
          SqsMetadataAccessor,
          SqsManager,
          SqsExplorer,
          OrdersHandler,
          BatchOrdersHandler,
        ],
      }).compile();

      const exp = mod.get(SqsExplorer);
      const mgr = mod.get(SqsManager);
      jest.spyOn(mgr, 'register').mockImplementation(jest.fn());
      jest.spyOn(mgr, 'registerBatch').mockImplementation(jest.fn());

      expect(() => exp.onModuleInit()).toThrow('A queue can only have one handler type');
    });

    it('two @SqsHandlerBatch for the same queue throws at init', async () => {
      const batchMeta: SqsBatchHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_BATCH_HANDLER_METADATA,
        batchMeta,
        BatchOrdersHandler.prototype.handleBatch,
      );
      Reflect.defineMetadata(
        SQS_BATCH_HANDLER_METADATA,
        batchMeta,
        AnotherBatchOrdersHandler.prototype.handleBatch,
      );

      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1' });
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });

      const mod = await Test.createTestingModule({
        imports: [DiscoveryModule],
        providers: [
          { provide: SqsRegistry, useValue: registry },
          SqsExceptionHandler,
          SqsMetadataAccessor,
          SqsManager,
          SqsExplorer,
          BatchOrdersHandler,
          AnotherBatchOrdersHandler,
        ],
      }).compile();

      const exp = mod.get(SqsExplorer);
      const mgr = mod.get(SqsManager);
      jest.spyOn(mgr, 'registerBatch').mockImplementation(jest.fn());

      expect(() => exp.onModuleInit()).toThrow('A queue can only have one handler type');
    });
  });

  it('emits a structured warning when handler class is request-scoped', async () => {
    const warnSpy = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);

    const accessor = new SqsMetadataAccessor();
    jest.spyOn(accessor, 'isRequestScoped').mockReturnValue(true);

    const registry = new SqsRegistry();
    registry.init({ region: 'us-east-1' });
    registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });

    const module = await Test.createTestingModule({
      imports: [DiscoveryModule],
      providers: [
        { provide: SqsRegistry, useValue: registry },
        SqsExceptionHandler,
        { provide: SqsMetadataAccessor, useValue: accessor },
        SqsManager,
        SqsExplorer,
        OrdersHandler,
      ],
    }).compile();

    const exp = module.get(SqsExplorer);
    const mgr = module.get(SqsManager);
    jest.spyOn(mgr, 'register').mockImplementation(jest.fn());

    exp.onModuleInit();

    expect(warnSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        message: 'Request-scoped handler detected — singleton instance will be used',
        queue: 'orders',
        handler: 'OrdersHandler',
      }),
      'SqsExplorer',
    );
    warnSpy.mockRestore();
  });

  describe('debug logging — discovery', () => {
    let debugSpy: jest.SpyInstance;

    beforeEach(() => {
      debugSpy = jest.spyOn(Logger.prototype, 'debug').mockImplementation(() => undefined);
    });

    afterEach(() => {
      debugSpy.mockRestore();
    });

    it('emits "SQS handler mapped" debug log for each @SqsHandler discovered', () => {
      explorer.onModuleInit();
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS handler mapped',
          queue: 'orders',
          handlerType: 'single',
          handler: expect.stringContaining('OrdersHandler'),
        }),
        'SqsExplorer',
      );
    });

    it('emits "SQS batch handler mapped" debug log for each @SqsHandlerBatch discovered', async () => {
      const batchMeta: SqsBatchHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_BATCH_HANDLER_METADATA,
        batchMeta,
        BatchOrdersHandler.prototype.handleBatch,
      );

      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1' });
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });

      const mod = await Test.createTestingModule({
        imports: [DiscoveryModule],
        providers: [
          { provide: SqsRegistry, useValue: registry },
          SqsExceptionHandler,
          SqsMetadataAccessor,
          SqsManager,
          SqsExplorer,
          BatchOrdersHandler,
        ],
      }).compile();

      const exp = mod.get(SqsExplorer);
      const mgr = mod.get(SqsManager);
      jest.spyOn(mgr, 'registerBatch').mockImplementation(jest.fn());

      exp.onModuleInit();

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS batch handler mapped',
          queue: 'orders',
          handlerType: 'batch',
        }),
        'SqsExplorer',
      );
    });

    it('includes pipe names in the debug log', () => {
      class MyPipe {
        transform(v: unknown) {
          return v;
        }
      }
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [MyPipe] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, OrdersHandler.prototype.handle);

      explorer.onModuleInit();

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ pipes: expect.arrayContaining(['MyPipe']) }),
        'SqsExplorer',
      );
    });

    it('includes an empty pipes array when no pipes are declared', () => {
      explorer.onModuleInit();
      expect(debugSpy).toHaveBeenCalledWith(expect.objectContaining({ pipes: [] }), 'SqsExplorer');
    });

    it('emits "SQS transport initialized" summary at end of onModuleInit', () => {
      explorer.onModuleInit();
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS transport initialized',
          handlers: 1,
          queues: 1,
        }),
        'SqsExplorer',
      );
    });

    it('summary reflects correct handler/queue counts for fan-out (2 handlers, 1 queue)', async () => {
      @Injectable()
      class FanoutHandlerA {
        handle() {}
      }

      @Injectable()
      class FanoutHandlerB {
        handle() {}
      }

      const meta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, meta, FanoutHandlerA.prototype.handle);
      Reflect.defineMetadata(SQS_HANDLER_METADATA, meta, FanoutHandlerB.prototype.handle);

      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1' });
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });

      const mod = await Test.createTestingModule({
        imports: [DiscoveryModule],
        providers: [
          { provide: SqsRegistry, useValue: registry },
          SqsExceptionHandler,
          SqsMetadataAccessor,
          SqsManager,
          SqsExplorer,
          FanoutHandlerA,
          FanoutHandlerB,
        ],
      }).compile();

      const exp = mod.get(SqsExplorer);
      const mgr = mod.get(SqsManager);
      jest.spyOn(mgr, 'register').mockImplementation(jest.fn());

      exp.onModuleInit();

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS transport initialized', handlers: 2, queues: 1 }),
        'SqsExplorer',
      );
    });

    it('emits only the initialized summary when no handlers are found', async () => {
      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1' });

      const mod = await Test.createTestingModule({
        imports: [DiscoveryModule],
        providers: [
          { provide: SqsRegistry, useValue: registry },
          SqsExceptionHandler,
          SqsMetadataAccessor,
          SqsManager,
          SqsExplorer,
          NoDecoratorHandler,
        ],
      }).compile();

      mod.get(SqsExplorer).onModuleInit();

      const handlerMappedCalls = debugSpy.mock.calls.filter(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          ['SQS handler mapped', 'SQS batch handler mapped'].includes(
            (c[0] as Record<string, unknown>).message as string,
          ),
      );
      expect(handlerMappedCalls).toHaveLength(0);
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS transport initialized', handlers: 0, queues: 0 }),
        'SqsExplorer',
      );
    });
  });

  describe('inferredType population', () => {
    it('populates inferredType from design:paramtypes for each param', () => {
      class OrderDto {}
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, OrdersHandler.prototype, 'handle');
      Reflect.defineMetadata('design:paramtypes', [OrderDto], OrdersHandler.prototype, 'handle');

      explorer.onModuleInit();

      const [opts] = (manager.register as jest.Mock).mock.calls[0] as [RegisterHandlerOptions];
      const payloadParam = opts.paramsMeta.find((m) => m.type === 'payload');
      expect(payloadParam?.inferredType).toBe(OrderDto);
    });

    it('sets inferredType to SqsAckRef for ack-typed params', () => {
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'ack', pipes: [] }];
      Reflect.defineMetadata(SQS_ACK_METADATA, paramMeta, OrdersHandler.prototype, 'handle');
      Reflect.defineMetadata('design:paramtypes', [SqsAckRef], OrdersHandler.prototype, 'handle');

      explorer.onModuleInit();

      const [opts] = (manager.register as jest.Mock).mock.calls[0] as [RegisterHandlerOptions];
      const ackParam = opts.paramsMeta.find((m) => m.type === 'ack');
      expect(ackParam?.inferredType).toBe(SqsAckRef);
    });

    it('sets inferredType to Object for Record<string, string> params', () => {
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'messageAttributes', pipes: [] }];
      Reflect.defineMetadata(
        SQS_MESSAGE_ATTRIBUTES_METADATA,
        paramMeta,
        OrdersHandler.prototype,
        'handle',
      );
      Reflect.defineMetadata('design:paramtypes', [Object], OrdersHandler.prototype, 'handle');

      explorer.onModuleInit();

      const [opts] = (manager.register as jest.Mock).mock.calls[0] as [RegisterHandlerOptions];
      const headersParam = opts.paramsMeta.find((m) => m.type === 'messageAttributes');
      expect(headersParam?.inferredType).toBe(Object);
    });
  });
});
