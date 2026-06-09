jest.mock('sqs-consumer');
jest.mock('@aws-sdk/client-sqs');

import type { Message } from '@aws-sdk/client-sqs';
import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import type { ArgumentsHost, ExceptionFilter } from '@nestjs/common';
import { BadRequestException, Catch, Injectable, UseFilters } from '@nestjs/common';
import { DiscoveryModule } from '@nestjs/core';
import { Test, type TestingModule } from '@nestjs/testing';
import { IsString } from 'class-validator';
import { ClsService } from 'nestjs-cls';
import { Consumer } from 'sqs-consumer';

import { SqsValidationPipe } from '../../src/pipes/sqs-validation.pipe';
import { SqsAckRef } from '../../src/sqs.ack';
import {
  SQS_ACK_METADATA,
  SQS_CLS_SERVICE,
  SQS_CORRELATION_ID_ATTRIBUTE,
  SQS_HANDLER_METADATA,
  SQS_PAYLOAD_METADATA,
} from '../../src/sqs.constants';
import { SqsExceptionHandler } from '../../src/sqs.exception-handler';
import { SqsMessageValidationException } from '../../src/sqs.exceptions';
import { SqsExplorer } from '../../src/sqs.explorer';
import type { SqsHandlerMetadata, SqsParamMetadata } from '../../src/sqs.interfaces';
import { SqsManager } from '../../src/sqs.manager';
import { SqsMetadataAccessor } from '../../src/sqs.metadata-accessor';
import { SqsRegistry } from '../../src/sqs.registry';

// --- DTOs ---------------------------------------------------------------

class OrderDto {
  @IsString()
  orderId!: string;
}

class TransientException extends Error {}

// --- Handler stubs (defined at file scope so decorators work) -----------

@Injectable()
class PayloadHandler {
  async handle(_payload: unknown): Promise<void> {}
}

@Injectable()
class AckHandler {
  async handle(ack: SqsAckRef): Promise<void> {
    await ack.ack();
  }
}

@Injectable()
class ValidationHandler {
  async handle(_payload: unknown): Promise<void> {}
}

@Catch(TransientException)
class SwallowFilter implements ExceptionFilter {
  catch(_exc: TransientException, _host: ArgumentsHost): void {
    // swallow — message treated as success (deleted)
  }
}

@Injectable()
class SwallowFilteredHandler {
  @UseFilters(SwallowFilter)
  async handle(): Promise<void> {
    throw new TransientException('transient');
  }
}

@Catch(TransientException)
class RethrowFilter implements ExceptionFilter {
  catch(exc: TransientException, _host: ArgumentsHost): never {
    throw exc;
  }
}

@Injectable()
class RethrowFilteredHandler {
  @UseFilters(RethrowFilter)
  async handle(): Promise<void> {
    throw new TransientException('retry');
  }
}

@Injectable()
class FanoutHandlerA {
  async handle(): Promise<void> {}
}

@Injectable()
class FanoutHandlerB {
  async handle(): Promise<void> {}
}

@Injectable()
class FanoutFailHandler {
  async handle(): Promise<void> {}
}

// --- Helpers ------------------------------------------------------------

type BatchFn = (messages: Message[]) => Promise<void>;

const mockStart = jest.fn();
const mockStop = jest.fn();
const mockOn = jest.fn();
const mockCreate = jest.fn().mockReturnValue({
  start: mockStart,
  stop: mockStop,
  on: mockOn,
  status: { isRunning: true },
});
(Consumer.create as jest.Mock) = mockCreate;

let mockSend: jest.Mock;

const captureBatch = (): { fn: BatchFn | undefined } => {
  const ref: { fn: BatchFn | undefined } = { fn: undefined };
  mockCreate.mockImplementationOnce((opts: { handleMessageBatch: BatchFn }) => {
    ref.fn = opts.handleMessageBatch;
    return { start: mockStart, stop: mockStop, on: mockOn, status: { isRunning: true } };
  });
  return ref;
};

const buildModule = async (
  providers: Parameters<typeof Test.createTestingModule>[0]['providers'] = [],
  queueName = 'orders',
): Promise<TestingModule> => {
  const registry = new SqsRegistry();
  registry.init({ region: 'us-east-1' });
  registry.addQueue({ name: queueName, queueUrl: `https://sqs/${queueName}` });

  return Test.createTestingModule({
    imports: [DiscoveryModule],
    providers: [
      { provide: SqsRegistry, useValue: registry },
      SqsExceptionHandler,
      SqsMetadataAccessor,
      SqsManager,
      SqsExplorer,
      ...providers,
    ],
  }).compile();
};

// --- Tests --------------------------------------------------------------

describe('SqsModule integration', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    mockSend = jest.fn().mockResolvedValue({});
    (SQSClient as jest.Mock).mockImplementation(() => ({ send: mockSend }));
    mockCreate.mockReturnValue({
      start: mockStart,
      stop: mockStop,
      on: mockOn,
      status: { isRunning: true },
    });
  });

  describe('pipeline completo', () => {
    it('dispatches message to handler with parsed payload and acks via DeleteMessageCommand', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, PayloadHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, PayloadHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([PayloadHandler]);
      const handler = module.get(PayloadHandler);
      jest.spyOn(handler, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      const message: Message = { Body: JSON.stringify({ orderId: 'abc' }), ReceiptHandle: 'rh-1' };
      await batchRef.fn!([message]);

      expect(handler.handle).toHaveBeenCalledWith({ orderId: 'abc' });
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });

    it('injects SqsAckRef when handler declares @Ack() param and acks via DeleteMessageCommand', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, AckHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'ack', pipes: [] }];
      Reflect.defineMetadata(SQS_ACK_METADATA, paramMeta, AckHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([AckHandler]);
      const handler = module.get(AckHandler);
      const handleSpy = jest.spyOn(handler, 'handle');
      module.get(SqsExplorer).onModuleInit();

      const message: Message = { Body: '{}', ReceiptHandle: 'rh-2' };
      await batchRef.fn!([message]);

      const receivedAck = (handleSpy.mock.calls[0] as [SqsAckRef])[0];
      expect(receivedAck).toBeInstanceOf(SqsAckRef);
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });
  });

  describe('validation pipe', () => {
    it('SqsValidationPipe throws SqsMessageValidationException → nack() called, message requeued for DLQ', async () => {
      const warnSpy = jest
        .spyOn(
          // eslint-disable-next-line @typescript-eslint/no-require-imports -- dynamic import for spy
          require('@nestjs/common').Logger.prototype,
          'warn',
        )
        .mockImplementation(() => undefined);

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, ValidationHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [
        { index: 0, type: 'payload', pipes: [new SqsValidationPipe(OrderDto)] },
      ];
      Reflect.defineMetadata(
        SQS_PAYLOAD_METADATA,
        paramMeta,
        ValidationHandler.prototype,
        'handle',
      );

      const batchRef = captureBatch();
      const module = await buildModule([ValidationHandler]);
      module.get(SqsExplorer).onModuleInit();

      const invalidMessage: Message = {
        Body: '{"wrongField": 123}',
        MessageId: 'val-msg',
        ReceiptHandle: 'rh-3',
      };
      await batchRef.fn!([invalidMessage]);

      const nackCalls = mockSend.mock.calls.filter(
        (c) => c[0] instanceof ChangeMessageVisibilityCommand,
      );
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(nackCalls).toHaveLength(1);
      expect(deleteCalls).toHaveLength(0);
      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS message failed validation — requeueing for DLQ',
          queue: 'orders',
          messageId: 'val-msg',
        }),
        'SqsManager',
      );
      warnSpy.mockRestore();
    });
  });

  describe('exception filter', () => {
    it('filter that swallows error causes message ACK (DeleteMessageCommand called)', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_HANDLER_METADATA,
        handlerMeta,
        SwallowFilteredHandler.prototype.handle,
      );

      const batchRef = captureBatch();
      const module = await buildModule([SwallowFilteredHandler]);
      module.get(SqsExplorer).onModuleInit();

      const message: Message = { Body: '{}', ReceiptHandle: 'rh-4' };
      await batchRef.fn!([message]);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });

    it('filter that re-throws keeps message in queue (no DeleteMessageCommand)', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_HANDLER_METADATA,
        handlerMeta,
        RethrowFilteredHandler.prototype.handle,
      );

      const batchRef = captureBatch();
      const module = await buildModule([RethrowFilteredHandler]);
      module.get(SqsExplorer).onModuleInit();

      const message: Message = { Body: '{}', ReceiptHandle: 'rh-5' };
      await batchRef.fn!([message]);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(0);
    });
  });

  describe('fan-out', () => {
    it('calls both handlers for the same queue and acks the message', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, FanoutHandlerA.prototype.handle);
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, FanoutHandlerB.prototype.handle);

      const batchRef = captureBatch();
      const module = await buildModule([FanoutHandlerA, FanoutHandlerB]);
      const a = module.get(FanoutHandlerA);
      const b = module.get(FanoutHandlerB);
      jest.spyOn(a, 'handle').mockResolvedValue(undefined);
      jest.spyOn(b, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      const message: Message = { Body: '{}', ReceiptHandle: 'rh-6' };
      await batchRef.fn!([message]);

      expect(a.handle).toHaveBeenCalledTimes(1);
      expect(b.handle).toHaveBeenCalledTimes(1);
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });

    it('does not send DeleteMessageCommand if any fan-out handler fails', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, FanoutHandlerA.prototype.handle);
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, FanoutFailHandler.prototype.handle);

      const batchRef = captureBatch();
      const module = await buildModule([FanoutHandlerA, FanoutFailHandler]);
      const a = module.get(FanoutHandlerA);
      const fail = module.get(FanoutFailHandler);
      jest.spyOn(a, 'handle').mockResolvedValue(undefined);
      jest.spyOn(fail, 'handle').mockRejectedValue(new Error('fail'));
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{}', ReceiptHandle: 'rh-7' }]);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(0);
    });
  });

  describe('queue not registered', () => {
    it('throws SqsQueueNotFoundException when handler references unknown queue', () => {
      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1' });

      const manager = new SqsManager(registry, new SqsExceptionHandler());
      expect(() =>
        manager.register({
          queueName: 'unknown-queue',
          target: {},
          methodName: 'handle',
          pipes: [],
          paramsMeta: [],
          filters: [],
          handlerType: 'single',
        }),
      ).toThrow('unknown-queue');
    });
  });

  describe('auto-validation via design:paramtypes', () => {
    it('valid DTO payload is dispatched to handler and message is acked', async () => {
      @Injectable()
      class AutoValidHandler {
        async handle(_payload: OrderDto): Promise<void> {}
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, AutoValidHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, AutoValidHandler.prototype, 'handle');
      Reflect.defineMetadata('design:paramtypes', [OrderDto], AutoValidHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([AutoValidHandler]);
      const handler = module.get(AutoValidHandler);
      const handleSpy = jest.spyOn(handler, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([
        { Body: JSON.stringify({ orderId: 'ord-123' }), ReceiptHandle: 'rh-auto-1' },
      ]);

      expect(handleSpy).toHaveBeenCalledTimes(1);
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });

    it('invalid DTO payload → SqsMessageValidationException nacked (requeued for DLQ via redrive policy)', async () => {
      @Injectable()
      class AutoValidHandler {
        async handle(_payload: OrderDto): Promise<void> {}
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, AutoValidHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, AutoValidHandler.prototype, 'handle');
      Reflect.defineMetadata('design:paramtypes', [OrderDto], AutoValidHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([AutoValidHandler]);
      const handler = module.get(AutoValidHandler);
      const handleSpy = jest.spyOn(handler, 'handle');
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([
        { Body: JSON.stringify({ wrongField: 123 }), ReceiptHandle: 'rh-auto-2' },
      ]);

      // Pipe throws before handler runs
      expect(handleSpy).not.toHaveBeenCalled();
      // nack() → ChangeMessageVisibilityCommand — message requeued, not deleted
      const nackCalls = mockSend.mock.calls.filter(
        (c) => c[0] instanceof ChangeMessageVisibilityCommand,
      );
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(nackCalls).toHaveLength(1);
      expect(deleteCalls).toHaveLength(0);
    });

    it('explicit handler pipe takes precedence — SqsValidationPipe is not auto-instantiated', async () => {
      @Injectable()
      class AutoValidHandler {
        async handle(_payload: OrderDto): Promise<void> {}
      }

      const passthrough = { transform: jest.fn().mockImplementation((v: unknown) => v) };
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [passthrough] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, AutoValidHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, AutoValidHandler.prototype, 'handle');
      Reflect.defineMetadata('design:paramtypes', [OrderDto], AutoValidHandler.prototype, 'handle');

      const validateSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');

      const batchRef = captureBatch();
      const module = await buildModule([AutoValidHandler]);
      const handler = module.get(AutoValidHandler);
      jest.spyOn(handler, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{"wrongField":1}', ReceiptHandle: 'rh-auto-3' }]);

      expect(validateSpy).not.toHaveBeenCalled();
      validateSpy.mockRestore();
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });

    it('String-typed payload skips auto-validation — handler is called normally', async () => {
      @Injectable()
      class StringPayloadHandler {
        async handle(_payload: string): Promise<void> {}
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_HANDLER_METADATA,
        handlerMeta,
        StringPayloadHandler.prototype.handle,
      );
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(
        SQS_PAYLOAD_METADATA,
        paramMeta,
        StringPayloadHandler.prototype,
        'handle',
      );
      Reflect.defineMetadata(
        'design:paramtypes',
        [String],
        StringPayloadHandler.prototype,
        'handle',
      );

      const batchRef = captureBatch();
      const module = await buildModule([StringPayloadHandler]);
      const handler = module.get(StringPayloadHandler);
      const handleSpy = jest.spyOn(handler, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '"hello"', ReceiptHandle: 'rh-auto-4' }]);

      expect(handleSpy).toHaveBeenCalledTimes(1);
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });

    it('undefined inferredType (no paramtypes set) skips auto-validation', async () => {
      @Injectable()
      class UntypedHandler {
        async handle(_payload: unknown): Promise<void> {}
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, UntypedHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, UntypedHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([UntypedHandler]);
      const handler = module.get(UntypedHandler);
      const handleSpy = jest.spyOn(handler, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{"any":1}', ReceiptHandle: 'rh-auto-5' }]);

      expect(handleSpy).toHaveBeenCalledTimes(1);
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });
  });

  describe('validation error — DLQ routing', () => {
    let warnSpy: jest.SpyInstance;

    beforeEach(() => {
      warnSpy = jest
        .spyOn(
          // eslint-disable-next-line @typescript-eslint/no-require-imports -- dynamic import for spy
          require('@nestjs/common').Logger.prototype,
          'warn',
        )
        .mockImplementation(() => undefined);
    });

    afterEach(() => {
      warnSpy.mockRestore();
    });

    it('SqsMessageValidationException from handler → logger.warn emitted and message nacked (requeued)', async () => {
      @Injectable()
      class BadPayloadHandler {
        async handle(): Promise<void> {
          throw new SqsMessageValidationException('orderId must be a string');
        }
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, BadPayloadHandler.prototype.handle);

      const batchRef = captureBatch();
      const module = await buildModule([BadPayloadHandler]);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{}', MessageId: 'dlq-1', ReceiptHandle: 'rh-dlq-1' }]);

      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS message failed validation — requeueing for DLQ',
          queue: 'orders',
          messageId: 'dlq-1',
        }),
        'SqsManager',
      );
      const nackCalls = mockSend.mock.calls.filter(
        (c) => c[0] instanceof ChangeMessageVisibilityCommand,
      );
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(nackCalls).toHaveLength(1);
      expect(deleteCalls).toHaveLength(0);
    });

    it('BadRequestException from handler → NOT treated as validation error (generic retry, no nack)', async () => {
      @Injectable()
      class ManualBadRequestHandler {
        async handle(): Promise<void> {
          throw new BadRequestException('manual bad request');
        }
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_HANDLER_METADATA,
        handlerMeta,
        ManualBadRequestHandler.prototype.handle,
      );

      const batchRef = captureBatch();
      const module = await buildModule([ManualBadRequestHandler]);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{}', MessageId: 'bre-1', ReceiptHandle: 'rh-bre-1' }]);

      const validationWarns = warnSpy.mock.calls.filter(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          (c[0] as Record<string, unknown>).message ===
            'SQS message failed validation — requeueing for DLQ',
      );
      expect(validationWarns).toHaveLength(0);
      // message stays in queue — no immediate nack
      const nackCalls = mockSend.mock.calls.filter(
        (c) => c[0] instanceof ChangeMessageVisibilityCommand,
      );
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(nackCalls).toHaveLength(0);
      expect(deleteCalls).toHaveLength(0);
    });

    it('SqsMessageValidationException with @UseFilters → filter has precedence, auto-handling skipped', async () => {
      @Catch(SqsMessageValidationException)
      class ValidationFilter implements ExceptionFilter {
        catch(_exc: SqsMessageValidationException, _host: ArgumentsHost): void {
          // swallow — filter decides what to do
        }
      }

      @Injectable()
      class FilteredValidationHandler {
        @UseFilters(ValidationFilter)
        async handle(): Promise<void> {
          throw new SqsMessageValidationException('invalid data');
        }
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_HANDLER_METADATA,
        handlerMeta,
        FilteredValidationHandler.prototype.handle,
      );

      const batchRef = captureBatch();
      const module = await buildModule([FilteredValidationHandler]);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{}', MessageId: 'filter-1', ReceiptHandle: 'rh-f-1' }]);

      const validationWarns = warnSpy.mock.calls.filter(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          (c[0] as Record<string, unknown>).message ===
            'SQS message failed validation — requeueing for DLQ',
      );
      expect(validationWarns).toHaveLength(0);
    });

    it('SqsMessageValidationException in batch → all messages nacked (requeued for DLQ)', async () => {
      @Injectable()
      class BatchValidHandler {
        async handle(): Promise<void> {
          throw new SqsMessageValidationException('batch validation error');
        }
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, BatchValidHandler.prototype.handle);

      const batchRef = captureBatch();
      const module = await buildModule([BatchValidHandler]);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([
        { Body: '{}', MessageId: 'bv-1', ReceiptHandle: 'rh-bv-1' },
        { Body: '{}', MessageId: 'bv-2', ReceiptHandle: 'rh-bv-2' },
        { Body: '{}', MessageId: 'bv-3', ReceiptHandle: 'rh-bv-3' },
      ]);

      const nackCalls = mockSend.mock.calls.filter(
        (c) => c[0] instanceof ChangeMessageVisibilityCommand,
      );
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(nackCalls).toHaveLength(3);
      expect(deleteCalls).toHaveLength(0);
    });

    it('Body absent → warn logado e mensagem nacked', async () => {
      @Injectable()
      class PayloadConsumer {
        async handle(_payload: unknown): Promise<void> {}
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, PayloadConsumer.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, PayloadConsumer.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([PayloadConsumer]);
      const handler = module.get(PayloadConsumer);
      const handleSpy = jest.spyOn(handler, 'handle');
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ MessageId: 'absent-1', ReceiptHandle: 'rh-absent-1' }]);

      expect(handleSpy).not.toHaveBeenCalled();
      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS message failed validation — requeueing for DLQ',
          error: expect.objectContaining({ message: 'SQS message body is empty or missing' }),
        }),
        'SqsManager',
      );
      const nackCalls = mockSend.mock.calls.filter(
        (c) => c[0] instanceof ChangeMessageVisibilityCommand,
      );
      expect(nackCalls).toHaveLength(1);
    });

    it('Body com JSON inválido → warn logado e mensagem nacked', async () => {
      @Injectable()
      class PayloadConsumer2 {
        async handle(_payload: unknown): Promise<void> {}
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, PayloadConsumer2.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, PayloadConsumer2.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([PayloadConsumer2]);
      const handler = module.get(PayloadConsumer2);
      const handleSpy = jest.spyOn(handler, 'handle');
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([
        { Body: '{invalid json', MessageId: 'bad-json-1', ReceiptHandle: 'rh-bj-1' },
      ]);

      expect(handleSpy).not.toHaveBeenCalled();
      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS message failed validation — requeueing for DLQ',
          error: expect.objectContaining({ message: expect.stringContaining('not valid JSON') }),
        }),
        'SqsManager',
      );
      const nackCalls = mockSend.mock.calls.filter(
        (c) => c[0] instanceof ChangeMessageVisibilityCommand,
      );
      expect(nackCalls).toHaveLength(1);
    });
  });

  describe('shouldDeleteMessages: false invariant', () => {
    it('Consumer.create is always called with shouldDeleteMessages: false', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, PayloadHandler.prototype.handle);

      captureBatch();
      const module = await buildModule([PayloadHandler]);
      module.get(SqsExplorer).onModuleInit();

      expect(mockCreate).toHaveBeenCalledWith(
        expect.objectContaining({ shouldDeleteMessages: false }),
      );
    });
  });

  describe('ack/nack logging', () => {
    let debugSpy: jest.SpyInstance;

    beforeEach(() => {
      debugSpy = jest
        .spyOn(
          // eslint-disable-next-line @typescript-eslint/no-require-imports -- dynamic import for spy
          require('@nestjs/common').Logger.prototype,
          'debug',
        )
        .mockImplementation(() => undefined);
    });

    afterEach(() => {
      debugSpy.mockRestore();
    });

    it('handler calling ack() → logger.debug "SQS message acked"', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, AckHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'ack', pipes: [] }];
      Reflect.defineMetadata(SQS_ACK_METADATA, paramMeta, AckHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([AckHandler]);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{}', MessageId: 'ack-msg', ReceiptHandle: 'rh' }]);

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS message acked', queue: 'orders' }),
        'SqsManager',
      );
    });

    it('handler calling nack() → logger.debug "SQS message nacked"', async () => {
      @Injectable()
      class NackHandler {
        async handle(ack: SqsAckRef): Promise<void> {
          await ack.nack();
        }
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, NackHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'ack', pipes: [] }];
      Reflect.defineMetadata(SQS_ACK_METADATA, paramMeta, NackHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([NackHandler]);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{}', MessageId: 'nack-msg', ReceiptHandle: 'rh' }]);

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS message nacked', queue: 'orders' }),
        'SqsManager',
      );
    });

    it('handler calls ack() twice → warn logged, dispatch does not treat as error', async () => {
      @Injectable()
      class DoubleAckHandler {
        async handle(ack: SqsAckRef): Promise<void> {
          await ack.ack();
          await ack.ack(); // duplicate
        }
      }

      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, DoubleAckHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'ack', pipes: [] }];
      Reflect.defineMetadata(SQS_ACK_METADATA, paramMeta, DoubleAckHandler.prototype, 'handle');

      const warnSpy = jest
        .spyOn(
          // eslint-disable-next-line @typescript-eslint/no-require-imports -- dynamic import for spy
          require('@nestjs/common').Logger.prototype,
          'warn',
        )
        .mockImplementation(() => undefined);

      const batchRef = captureBatch();
      const module = await buildModule([DoubleAckHandler]);
      module.get(SqsExplorer).onModuleInit();

      await expect(
        batchRef.fn!([{ Body: '{}', MessageId: 'double-ack', ReceiptHandle: 'rh' }]),
      ).resolves.toBeUndefined();

      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS ack called after message already handled — possible handler bug',
        }),
        'SqsManager',
      );

      warnSpy.mockRestore();
    });

    it('batch of 3 messages → logger.debug "SQS batch received" with count: 3', async () => {
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, handlerMeta, PayloadHandler.prototype.handle);
      const paramMeta: SqsParamMetadata[] = [{ index: 0, type: 'payload', pipes: [] }];
      Reflect.defineMetadata(SQS_PAYLOAD_METADATA, paramMeta, PayloadHandler.prototype, 'handle');

      const batchRef = captureBatch();
      const module = await buildModule([PayloadHandler]);
      jest.spyOn(module.get(PayloadHandler), 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      const messages: Message[] = [
        { Body: '{}', MessageId: 'b1', ReceiptHandle: 'rh-1' },
        { Body: '{}', MessageId: 'b2', ReceiptHandle: 'rh-2' },
        { Body: '{}', MessageId: 'b3', ReceiptHandle: 'rh-3' },
      ];
      await batchRef.fn!(messages);

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS batch received', count: 3 }),
        'SqsManager',
      );
    });
  });

  describe('CLS requestId propagation', () => {
    const makeClsService = (): ClsService => {
      const store = new Map<string, unknown>();
      return {
        run: jest.fn().mockImplementation(async (fn: () => Promise<void>) => fn()),
        set: jest.fn().mockImplementation((k: string, v: unknown) => store.set(k, v)),
        get: jest.fn().mockImplementation((k: string) => store.get(k)),
      } as unknown as ClsService;
    };

    const buildModuleWithCls = async (
      cls: ClsService,
      providers: Parameters<typeof Test.createTestingModule>[0]['providers'] = [],
      queueName = 'orders',
    ): Promise<TestingModule> => {
      const registry = new SqsRegistry();
      registry.init({ region: 'us-east-1', cls: { enabled: true } });
      registry.addQueue({ name: queueName, queueUrl: `https://sqs/${queueName}` });

      return Test.createTestingModule({
        imports: [DiscoveryModule],
        providers: [
          { provide: SqsRegistry, useValue: registry },
          { provide: SQS_CLS_SERVICE, useValue: cls },
          SqsExceptionHandler,
          SqsMetadataAccessor,
          SqsManager,
          SqsExplorer,
          ...providers,
        ],
      }).compile();
    };

    it('handler receives propagated requestId from message x-request-id attribute', async () => {
      @Injectable()
      class CorrelationHandler {
        async handle(): Promise<void> {}
      }

      const cls = makeClsService();
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_HANDLER_METADATA,
        handlerMeta,
        CorrelationHandler.prototype.handle,
      );

      const batchRef = captureBatch();
      const module = await buildModuleWithCls(cls, [CorrelationHandler]);
      const handler = module.get(CorrelationHandler);
      jest.spyOn(handler, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([
        {
          Body: '{}',
          MessageId: 'msg-123',
          ReceiptHandle: 'rh-1',
          MessageAttributes: {
            [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'http-req-abc' },
          },
        },
      ]);

      expect(cls.set).toHaveBeenCalledWith('requestId', 'http-req-abc');
      expect(cls.set).toHaveBeenCalledWith('correlationSource', 'propagated');
    });

    it('handler receives messageId as requestId when no x-request-id propagated', async () => {
      @Injectable()
      class NoCorrelationHandler {
        async handle(): Promise<void> {}
      }

      const cls = makeClsService();
      const handlerMeta: SqsHandlerMetadata = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(
        SQS_HANDLER_METADATA,
        handlerMeta,
        NoCorrelationHandler.prototype.handle,
      );

      const batchRef = captureBatch();
      const module = await buildModuleWithCls(cls, [NoCorrelationHandler]);
      const handler = module.get(NoCorrelationHandler);
      jest.spyOn(handler, 'handle').mockResolvedValue(undefined);
      module.get(SqsExplorer).onModuleInit();

      await batchRef.fn!([{ Body: '{}', MessageId: 'fallback-id', ReceiptHandle: 'rh-2' }]);

      expect(cls.set).toHaveBeenCalledWith('requestId', 'fallback-id');
      expect(cls.set).toHaveBeenCalledWith('correlationSource', 'generated');
    });
  });
});
