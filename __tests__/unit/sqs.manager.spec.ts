jest.mock('sqs-consumer');
jest.mock('@aws-sdk/client-sqs');
jest.mock('nestjs-cls');

import type { Message } from '@aws-sdk/client-sqs';
import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import { BadRequestException, Logger } from '@nestjs/common';
import { ClsService } from 'nestjs-cls';
import pLimit from 'p-limit';
import { Consumer } from 'sqs-consumer';

import { SqsValidationPipe } from '../../src/pipes/sqs-validation.pipe';
import { SQS_CORRELATION_ID_ATTRIBUTE } from '../../src/sqs.constants';
import { SqsExecutionContext } from '../../src/sqs.context';
import { SqsExceptionHandler } from '../../src/sqs.exception-handler';
import {
  SqsMessageValidationException,
  SqsQueueNotFoundException,
} from '../../src/sqs.exceptions';
import type {
  RegisterBatchHandlerOptions,
  RegisterHandlerOptions,
  SqsRootOptions,
  SqsQueueOptions,
} from '../../src/sqs.interfaces';
import { SqsManager } from '../../src/sqs.manager';
import { SqsRegistry } from '../../src/sqs.registry';

const mockStart = jest.fn();
const mockStop = jest.fn();
const mockOn = jest.fn();
const mockConsumerCreate = jest.fn().mockReturnValue({
  start: mockStart,
  stop: mockStop,
  on: mockOn,
  status: { isRunning: true },
});
(Consumer.create as jest.Mock) = mockConsumerCreate;

let mockSend: jest.Mock;

const makeRegistry = (
  queueOpts: Partial<SqsQueueOptions> = {},
  rootOpts: Partial<SqsRootOptions> = {},
): SqsRegistry => {
  const r = new SqsRegistry();
  r.init({ region: 'us-east-1', defaultBatchSize: 10, ...rootOpts });
  r.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders', ...queueOpts });
  return r;
};

const makeClsService = (): ClsService => {
  const store = new Map<string, unknown>();
  const cls = {
    run: jest.fn().mockImplementation(async (fn: () => Promise<void>) => {
      await fn();
    }),
    set: jest.fn().mockImplementation((key: string, value: unknown) => {
      store.set(key, value);
    }),
    get: jest.fn().mockImplementation((key: string) => store.get(key)),
  } as unknown as ClsService;
  return cls;
};

const makeHandlerOpts = (
  overrides: Partial<RegisterHandlerOptions> = {},
): RegisterHandlerOptions => ({
  queueName: 'orders',
  target: { handle: jest.fn() },
  methodName: 'handle',
  pipes: [],
  paramsMeta: [],
  filters: [],
  handlerType: 'single',
  ...overrides,
});

const makeBatchHandlerOpts = (
  overrides: Partial<RegisterBatchHandlerOptions> = {},
): RegisterBatchHandlerOptions => ({
  queueName: 'orders',
  target: { handle: jest.fn() },
  methodName: 'handle',
  pipes: [],
  paramsMeta: [],
  filters: [],
  handlerType: 'batch',
  ...overrides,
});

type BatchHandler = (msgs: Message[]) => Promise<void>;

const captureBatch = (): { handler: BatchHandler | undefined } => {
  const ref: { handler: BatchHandler | undefined } = { handler: undefined };
  mockConsumerCreate.mockImplementationOnce((opts: { handleMessageBatch: BatchHandler }) => {
    ref.handler = opts.handleMessageBatch;
    return { start: mockStart, stop: mockStop, on: mockOn, status: { isRunning: true } };
  });
  return ref;
};

describe('SqsManager', () => {
  let manager: SqsManager;

  beforeEach(() => {
    jest.clearAllMocks();
    mockSend = jest.fn().mockResolvedValue({});
    (SQSClient as jest.Mock).mockImplementation(() => ({ send: mockSend }));
    mockConsumerCreate.mockReturnValue({
      start: mockStart,
      stop: mockStop,
      on: mockOn,
      status: { isRunning: true },
    });
    manager = new SqsManager(makeRegistry(), new SqsExceptionHandler());
  });

  describe('register', () => {
    it('throws SqsQueueNotFoundException when queue is not in registry', () => {
      const unregistered = makeHandlerOpts({ queueName: 'missing' });
      expect(() => manager.register(unregistered)).toThrow(SqsQueueNotFoundException);
      expect(() => manager.register(unregistered)).toThrow('missing');
    });

    it('SqsQueueNotFoundException contains context SqsManager.register', () => {
      const unregistered = makeHandlerOpts({ queueName: 'missing' });
      let caught: unknown;
      try {
        manager.register(unregistered);
      } catch (e) {
        caught = e;
      }
      expect((caught as Error).message).toContain('SqsManager.register');
    });

    it('calls Consumer.create with merged queue options', () => {
      manager.register(makeHandlerOpts());
      expect(Consumer.create).toHaveBeenCalledWith(
        expect.objectContaining({ queueUrl: 'https://sqs/orders' }),
      );
    });

    it('passes shouldDeleteMessages: false to Consumer.create', () => {
      manager.register(makeHandlerOpts());
      expect(Consumer.create).toHaveBeenCalledWith(
        expect.objectContaining({ shouldDeleteMessages: false }),
      );
    });

    it('starts the consumer after creation', () => {
      manager.register(makeHandlerOpts());
      expect(mockStart).toHaveBeenCalledTimes(1);
    });

    it('reuses the existing consumer when register is called twice for same queue', () => {
      manager.register(makeHandlerOpts());
      manager.register(makeHandlerOpts());
      expect(Consumer.create).toHaveBeenCalledTimes(1);
    });

    it('fan-out: appends second handler without creating a new consumer', () => {
      const handler1 = makeHandlerOpts({ target: { handle: jest.fn() } });
      const handler2 = makeHandlerOpts({ target: { handle: jest.fn() } });
      manager.register(handler1);
      manager.register(handler2);
      expect(Consumer.create).toHaveBeenCalledTimes(1);
    });
  });

  describe('dispatch', () => {
    it('calls the handler method with resolved args', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const target = { handle };
      const opts = makeHandlerOpts({
        target,
        paramsMeta: [{ index: 0, type: 'payload', pipes: [] }],
      });
      const message: Message = { Body: JSON.stringify({ x: 1 }) };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      expect(handle).toHaveBeenCalledWith({ x: 1 });
    });

    it('passes an SqsExecutionContext for context params', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const target = { handle };
      const opts = makeHandlerOpts({
        target,
        paramsMeta: [{ index: 0, type: 'context', pipes: [] }],
      });
      const message: Message = { Body: '{}' };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      expect(handle).toHaveBeenCalledWith(expect.any(SqsExecutionContext));
    });

    it('does not re-throw when handler throws and no filter matches', async () => {
      const handle = jest.fn().mockRejectedValue(new Error('boom'));
      const opts = makeHandlerOpts({ target: { handle }, methodName: 'handle', filters: [] });
      const message: Message = { Body: '{}' };
      await expect(manager.dispatch(message, opts, 'https://sqs/orders')).resolves.toBeUndefined();
    });

    it('marks ack as failed when handler throws and no filter matches', async () => {
      const { SqsAckRef } = jest.requireActual<typeof import('../../src/sqs.ack')>(
        '../../src/sqs.ack',
      );
      const fakeClient = {
        send: jest.fn().mockResolvedValue({}),
      } as unknown as import('@aws-sdk/client-sqs').SQSClient;
      const ack = new SqsAckRef(fakeClient, 'https://sqs/orders', 'rh', 'msg-1', 'orders');

      const handle = jest.fn().mockRejectedValue(new Error('boom'));
      const opts = makeHandlerOpts({ target: { handle }, filters: [] });
      await manager.dispatch({ Body: '{}' }, opts, 'https://sqs/orders', ack);
      expect(ack.isFailed).toBe(true);
    });

    it('calls matching filter and does not mark ack as failed', async () => {
      const { SqsAckRef } = jest.requireActual<typeof import('../../src/sqs.ack')>(
        '../../src/sqs.ack',
      );
      const fakeClient = {
        send: jest.fn().mockResolvedValue({}),
      } as unknown as import('@aws-sdk/client-sqs').SQSClient;
      const ack = new SqsAckRef(fakeClient, 'https://sqs/orders', 'rh', 'msg-1', 'orders');

      class AppError extends Error {}
      const catchFn = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({
        target: { handle: jest.fn().mockRejectedValue(new AppError('handled')) },
        methodName: 'handle',
        filters: [{ func: catchFn, exceptionMetatypes: [AppError] }],
      });
      const message: Message = { Body: '{}' };
      await manager.dispatch(message, opts, 'https://sqs/orders', ack);
      expect(catchFn).toHaveBeenCalledTimes(1);
      expect(ack.isFailed).toBe(false);
    });

    it('marks ack as failed when filter re-throws', async () => {
      const { SqsAckRef } = jest.requireActual<typeof import('../../src/sqs.ack')>(
        '../../src/sqs.ack',
      );
      const fakeClient = {
        send: jest.fn().mockResolvedValue({}),
      } as unknown as import('@aws-sdk/client-sqs').SQSClient;
      const ack = new SqsAckRef(fakeClient, 'https://sqs/orders', 'rh', 'msg-1', 'orders');

      class RetryError extends Error {}
      const catchFn = jest.fn().mockRejectedValue(new RetryError('re-throw'));
      const opts = makeHandlerOpts({
        target: { handle: jest.fn().mockRejectedValue(new RetryError('original')) },
        methodName: 'handle',
        filters: [{ func: catchFn, exceptionMetatypes: [RetryError] }],
      });
      await manager.dispatch({ Body: '{}' }, opts, 'https://sqs/orders', ack);
      expect(ack.isFailed).toBe(true);
    });

    it('calls observabilityService.captureException on unhandled exception', async () => {
      const captureException = jest.fn();
      const obs = { captureException };
      manager = new SqsManager(makeRegistry(), new SqsExceptionHandler(), obs);

      const handle = jest.fn().mockRejectedValue(new Error('boom'));
      const opts = makeHandlerOpts({ target: { handle }, filters: [] });
      await manager.dispatch({ Body: '{}' }, opts, 'https://sqs/orders');
      expect(captureException).toHaveBeenCalledWith(
        expect.any(Error),
        expect.objectContaining({ queueName: 'orders', handlerType: 'single' }),
      );
    });

    it('does not call observabilityService when filter re-throws', async () => {
      const captureException = jest.fn();
      const obs = { captureException };
      manager = new SqsManager(makeRegistry(), new SqsExceptionHandler(), obs);

      class RetryError extends Error {}
      const catchFn = jest.fn().mockRejectedValue(new RetryError('re-throw'));
      const opts = makeHandlerOpts({
        target: { handle: jest.fn().mockRejectedValue(new RetryError('original')) },
        filters: [{ func: catchFn, exceptionMetatypes: [RetryError] }],
      });
      await manager.dispatch({ Body: '{}' }, opts, 'https://sqs/orders');
      expect(captureException).not.toHaveBeenCalled();
    });

    describe('validation error handling', () => {
      let warnSpy: jest.SpyInstance;

      beforeEach(() => {
        warnSpy = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      });

      afterEach(() => {
        warnSpy.mockRestore();
      });

      it('SqsMessageValidationException → logger.warn "SQS message failed validation — requeueing for DLQ"', async () => {
        const handle = jest
          .fn()
          .mockRejectedValue(new SqsMessageValidationException('orderId must be a string'));
        const opts = makeHandlerOpts({ target: { handle }, filters: [] });
        const message: Message = { Body: '{}', MessageId: 'val-1', ReceiptHandle: 'rh-val-1' };
        await manager.dispatch(message, opts, 'https://sqs/orders');
        expect(warnSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            message: 'SQS message failed validation — requeueing for DLQ',
            queue: 'orders',
            messageId: 'val-1',
          }),
          'SqsManager',
        );
      });

      it('SqsMessageValidationException → nack() called (ChangeMessageVisibilityCommand, not DeleteMessageCommand)', async () => {
        const handle = jest
          .fn()
          .mockRejectedValue(new SqsMessageValidationException('invalid payload'));
        const opts = makeHandlerOpts({ target: { handle }, filters: [] });
        await manager.dispatch(
          { Body: '{}', ReceiptHandle: 'rh-val-2' },
          opts,
          'https://sqs/orders',
        );
        const nackCalls = mockSend.mock.calls.filter(
          (c) => c[0] instanceof ChangeMessageVisibilityCommand,
        );
        const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
        expect(nackCalls).toHaveLength(1);
        expect(deleteCalls).toHaveLength(0);
      });

      it('SqsMessageValidationException → warn log contains error.details', async () => {
        const details = { field: 'orderId', constraint: 'must be a string' };
        const err = new SqsMessageValidationException('orderId must be a string', details);
        const handle = jest.fn().mockRejectedValue(err);
        const opts = makeHandlerOpts({ target: { handle }, filters: [] });
        await manager.dispatch({ Body: '{}', MessageId: 'val-3' }, opts, 'https://sqs/orders');
        expect(warnSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            error: expect.objectContaining({ details }),
          }),
          'SqsManager',
        );
      });

      it('SqsMessageValidationException → observabilityService.captureException is NOT called', async () => {
        const captureException = jest.fn();
        manager = new SqsManager(makeRegistry(), new SqsExceptionHandler(), { captureException });
        const handle = jest.fn().mockRejectedValue(new SqsMessageValidationException('invalid'));
        const opts = makeHandlerOpts({ target: { handle }, filters: [] });
        await manager.dispatch({ Body: '{}' }, opts, 'https://sqs/orders');
        expect(captureException).not.toHaveBeenCalled();
      });

      it('SqsMessageValidationException with matching @UseFilters → filter runs, auto-handling skipped', async () => {
        const catchFn = jest.fn().mockResolvedValue(undefined);
        const opts = makeHandlerOpts({
          target: {
            handle: jest.fn().mockRejectedValue(new SqsMessageValidationException('invalid')),
          },
          filters: [{ func: catchFn, exceptionMetatypes: [SqsMessageValidationException] }],
        });
        await manager.dispatch({ Body: '{}' }, opts, 'https://sqs/orders');
        expect(catchFn).toHaveBeenCalledTimes(1);
        const validationWarns = warnSpy.mock.calls.filter(
          (c) =>
            typeof c[0] === 'object' &&
            c[0] !== null &&
            (c[0] as Record<string, unknown>).message ===
              'SQS message failed validation — requeueing for DLQ',
        );
        expect(validationWarns).toHaveLength(0);
      });

      it('BadRequestException from handler → NOT treated as validation error (generic retry path, no nack)', async () => {
        const handle = jest.fn().mockRejectedValue(new BadRequestException('manual bad request'));
        const opts = makeHandlerOpts({ target: { handle }, filters: [] });
        await manager.dispatch({ Body: '{}', ReceiptHandle: 'rh-bre' }, opts, 'https://sqs/orders');
        const validationWarns = warnSpy.mock.calls.filter(
          (c) =>
            typeof c[0] === 'object' &&
            c[0] !== null &&
            (c[0] as Record<string, unknown>).message ===
              'SQS message failed validation — requeueing for DLQ',
        );
        expect(validationWarns).toHaveLength(0);
        // message stays in queue — no ack or nack
        const nackCalls = mockSend.mock.calls.filter(
          (c) => c[0] instanceof ChangeMessageVisibilityCommand,
        );
        const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
        expect(nackCalls).toHaveLength(0);
        expect(deleteCalls).toHaveLength(0);
      });

      it('non-SqsMessageValidationException → validation warn is NOT emitted', async () => {
        const handle = jest.fn().mockRejectedValue(new Error('database error'));
        const opts = makeHandlerOpts({ target: { handle }, filters: [] });
        await manager.dispatch({ Body: '{}' }, opts, 'https://sqs/orders');
        const validationWarns = warnSpy.mock.calls.filter(
          (c) =>
            typeof c[0] === 'object' &&
            c[0] !== null &&
            (c[0] as Record<string, unknown>).message ===
              'SQS message failed validation — requeueing for DLQ',
        );
        expect(validationWarns).toHaveLength(0);
      });

      it('dispatchBatch with SqsMessageValidationException → warn + nack emitted for each message', async () => {
        const handle = jest
          .fn()
          .mockRejectedValue(new SqsMessageValidationException('invalid batch payload'));
        const opts = makeBatchHandlerOpts({ target: { handle }, filters: [] });
        const messages: Message[] = [
          { Body: '{}', MessageId: 'b1', ReceiptHandle: 'rh-b1' },
          { Body: '{}', MessageId: 'b2', ReceiptHandle: 'rh-b2' },
          { Body: '{}', MessageId: 'b3', ReceiptHandle: 'rh-b3' },
        ];
        await manager.dispatchBatch(messages, opts, 'https://sqs/orders');
        const validationWarns = warnSpy.mock.calls.filter(
          (c) =>
            typeof c[0] === 'object' &&
            c[0] !== null &&
            (c[0] as Record<string, unknown>).message ===
              'SQS message failed validation — requeueing for DLQ',
        );
        expect(validationWarns).toHaveLength(3);
        const nackCalls = mockSend.mock.calls.filter(
          (c) => c[0] instanceof ChangeMessageVisibilityCommand,
        );
        const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
        expect(nackCalls).toHaveLength(3);
        expect(deleteCalls).toHaveLength(0);
      });

      it('Body absent (undefined) → handleValidationError called (warn + nack)', async () => {
        const opts = makeHandlerOpts({
          target: { handle: jest.fn() },
          paramsMeta: [{ index: 0, type: 'payload', pipes: [] }],
          filters: [],
        });
        await manager.dispatch({ ReceiptHandle: 'rh-absent' }, opts, 'https://sqs/orders');
        const validationWarns = warnSpy.mock.calls.filter(
          (c) =>
            typeof c[0] === 'object' &&
            c[0] !== null &&
            (c[0] as Record<string, unknown>).message ===
              'SQS message failed validation — requeueing for DLQ',
        );
        expect(validationWarns).toHaveLength(1);
        const nackCalls = mockSend.mock.calls.filter(
          (c) => c[0] instanceof ChangeMessageVisibilityCommand,
        );
        expect(nackCalls).toHaveLength(1);
      });

      it('Body empty string → handleValidationError called (warn + nack)', async () => {
        const opts = makeHandlerOpts({
          target: { handle: jest.fn() },
          paramsMeta: [{ index: 0, type: 'payload', pipes: [] }],
          filters: [],
        });
        await manager.dispatch({ Body: '', ReceiptHandle: 'rh-empty' }, opts, 'https://sqs/orders');
        const nackCalls = mockSend.mock.calls.filter(
          (c) => c[0] instanceof ChangeMessageVisibilityCommand,
        );
        expect(nackCalls).toHaveLength(1);
        expect(warnSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            message: 'SQS message failed validation — requeueing for DLQ',
          }),
          'SqsManager',
        );
      });

      it('Body with invalid JSON → handleValidationError called (warn + nack)', async () => {
        const opts = makeHandlerOpts({
          target: { handle: jest.fn() },
          paramsMeta: [{ index: 0, type: 'payload', pipes: [] }],
          filters: [],
        });
        await manager.dispatch(
          { Body: '{invalid json', ReceiptHandle: 'rh-badjson' },
          opts,
          'https://sqs/orders',
        );
        const nackCalls = mockSend.mock.calls.filter(
          (c) => c[0] instanceof ChangeMessageVisibilityCommand,
        );
        expect(nackCalls).toHaveLength(1);
        expect(warnSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            message: 'SQS message failed validation — requeueing for DLQ',
            error: expect.objectContaining({ message: expect.stringContaining('not valid JSON') }),
          }),
          'SqsManager',
        );
      });
    });
  });

  describe('resolveArgs', () => {
    it('returns args in correct param index order', async () => {
      const message: Message = {
        Body: JSON.stringify({ id: 1 }),
        MessageAttributes: { key: { DataType: 'String', StringValue: 'val' } },
      };
      const ctx = new SqsExecutionContext(message, 'orders', 'url');
      const args = await manager.resolveArgs(
        ctx,
        [
          { index: 1, type: 'messageAttributes', pipes: [] },
          { index: 0, type: 'payload', pipes: [] },
        ],
        [],
      );
      expect(args[0]).toEqual({ id: 1 });
      expect(args[1]).toEqual({ key: 'val' });
    });

    it('applies handler-level pipes before param-level pipes', async () => {
      const order: string[] = [];
      const pipeA = {
        transform: jest.fn().mockImplementation((v: unknown) => {
          order.push('A');
          return v;
        }),
      };
      const pipeB = {
        transform: jest.fn().mockImplementation((v: unknown) => {
          order.push('B');
          return v;
        }),
      };

      const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
      await manager.resolveArgs(ctx, [{ index: 0, type: 'payload', pipes: [pipeB] }], [pipeA]);
      expect(order).toEqual(['A', 'B']);
    });

    it('instantiates pipe class references', async () => {
      const transformSpy = jest.fn().mockImplementation((v: unknown) => v);
      class MyPipe {
        transform = transformSpy;
      }
      const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
      await manager.resolveArgs(ctx, [{ index: 0, type: 'payload', pipes: [MyPipe] }], []);
      expect(transformSpy).toHaveBeenCalled();
    });

    describe('auto-validation via inferredType', () => {
      afterEach(() => {
        jest.restoreAllMocks();
      });

      it('auto-instantiates SqsValidationPipe for payload when inferredType is a class and no pipes are set', async () => {
        class CreateOrderDto {}
        const transformSpy = jest
          .spyOn(SqsValidationPipe.prototype, 'transform')
          .mockResolvedValue({} as object);
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'payload', pipes: [], inferredType: CreateOrderDto }],
          [],
        );
        expect(transformSpy).toHaveBeenCalled();
      });

      it('auto-instantiates SqsValidationPipe for headers when inferredType is a class', async () => {
        class OrderHeadersDto {}
        const transformSpy = jest
          .spyOn(SqsValidationPipe.prototype, 'transform')
          .mockResolvedValue({} as object);
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'messageAttributes', pipes: [], inferredType: OrderHeadersDto }],
          [],
        );
        expect(transformSpy).toHaveBeenCalled();
      });

      it('does not apply auto-validation to context-typed params', async () => {
        class SomeDto {}
        const transformSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'context', pipes: [], inferredType: SomeDto }],
          [],
        );
        expect(transformSpy).not.toHaveBeenCalled();
      });

      it('does not apply auto-validation to ack-typed params', async () => {
        class SomeDto {}
        const transformSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'ack', pipes: [], inferredType: SomeDto }],
          [],
        );
        expect(transformSpy).not.toHaveBeenCalled();
      });

      it('skips auto-validation when a handler-level pipe is present', async () => {
        class CreateOrderDto {}
        const transformSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');
        const explicitPipe = { transform: jest.fn().mockImplementation((v: unknown) => v) };
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'payload', pipes: [], inferredType: CreateOrderDto }],
          [explicitPipe],
        );
        expect(transformSpy).not.toHaveBeenCalled();
      });

      it('skips auto-validation when a param-level pipe is present', async () => {
        class CreateOrderDto {}
        const transformSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');
        const explicitPipe = { transform: jest.fn().mockImplementation((v: unknown) => v) };
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'payload', pipes: [explicitPipe], inferredType: CreateOrderDto }],
          [],
        );
        expect(transformSpy).not.toHaveBeenCalled();
      });

      it('skips auto-validation when inferredType is String', async () => {
        const transformSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');
        const ctx = new SqsExecutionContext({ Body: '"hello"' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'payload', pipes: [], inferredType: String }],
          [],
        );
        expect(transformSpy).not.toHaveBeenCalled();
      });

      it('skips auto-validation when inferredType is Object', async () => {
        const transformSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(
          ctx,
          [{ index: 0, type: 'payload', pipes: [], inferredType: Object }],
          [],
        );
        expect(transformSpy).not.toHaveBeenCalled();
      });

      it('skips auto-validation when inferredType is undefined', async () => {
        const transformSpy = jest.spyOn(SqsValidationPipe.prototype, 'transform');
        const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
        await manager.resolveArgs(ctx, [{ index: 0, type: 'payload', pipes: [] }], []);
        expect(transformSpy).not.toHaveBeenCalled();
      });
    });
  });

  describe('ACK flow', () => {
    it('sends DeleteMessageCommand for each successfully processed message', async () => {
      const ref = captureBatch();
      const handle = jest.fn().mockResolvedValue(undefined);
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      const messages: Message[] = [
        { MessageId: '1', Body: '{}', ReceiptHandle: 'rh-1' },
        { MessageId: '2', Body: '{}', ReceiptHandle: 'rh-2' },
      ];
      await ref.handler!(messages);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(2);
    });

    it('does not send DeleteMessageCommand for messages whose handler threw', async () => {
      const ref = captureBatch();
      let callCount = 0;
      const handle = jest.fn().mockImplementation(() => {
        callCount++;
        if (callCount === 1) throw new Error('processing failed');
        return Promise.resolve();
      });
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      const messages: Message[] = [
        { MessageId: '1', Body: '{}', ReceiptHandle: 'rh-1' },
        { MessageId: '2', Body: '{}', ReceiptHandle: 'rh-2' },
      ];
      await ref.handler!(messages);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      // One delete sent — for the second message (the only one that succeeded)
      expect(deleteCalls).toHaveLength(1);
    });
  });

  describe('concurrency', () => {
    it('does not call pLimit when concurrency is not set', async () => {
      const ref = captureBatch();
      manager.register(makeHandlerOpts());
      await ref.handler!([{ Body: '{}' }]);
      expect(pLimit).not.toHaveBeenCalled();
    });

    it('calls pLimit(1) when concurrency is 1', () => {
      manager = new SqsManager(makeRegistry({ concurrency: 1 }), new SqsExceptionHandler());
      manager.register(makeHandlerOpts());
      expect(pLimit).toHaveBeenCalledWith(1);
    });

    it('calls pLimit(3) when concurrency is 3', () => {
      manager = new SqsManager(makeRegistry({ concurrency: 3 }), new SqsExceptionHandler());
      manager.register(makeHandlerOpts());
      expect(pLimit).toHaveBeenCalledWith(3);
    });

    it('concurrency: 1 serializes message processing', async () => {
      const ref = captureBatch();
      manager = new SqsManager(makeRegistry({ concurrency: 1 }), new SqsExceptionHandler());

      const concurrentCount = { current: 0, max: 0 };
      const handle = jest.fn().mockImplementation(async () => {
        concurrentCount.current++;
        concurrentCount.max = Math.max(concurrentCount.max, concurrentCount.current);
        await new Promise<void>((resolve) => setTimeout(resolve, 5));
        concurrentCount.current--;
      });
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      await ref.handler!([{ Body: '{}' }, { Body: '{}' }, { Body: '{}' }]);
      expect(concurrentCount.max).toBe(1);
    });

    it('concurrency: 3 allows up to 3 simultaneous messages', async () => {
      const ref = captureBatch();
      manager = new SqsManager(makeRegistry({ concurrency: 3 }), new SqsExceptionHandler());

      const concurrentCount = { current: 0, max: 0 };
      const handle = jest.fn().mockImplementation(async () => {
        concurrentCount.current++;
        concurrentCount.max = Math.max(concurrentCount.max, concurrentCount.current);
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
        concurrentCount.current--;
      });
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      await ref.handler!([
        { Body: '{}' },
        { Body: '{}' },
        { Body: '{}' },
        { Body: '{}' },
        { Body: '{}' },
      ]);
      expect(concurrentCount.max).toBeLessThanOrEqual(3);
      expect(concurrentCount.max).toBeGreaterThan(0);
    });

    it('fan-out with concurrency: 2 calls all handlers for each message', async () => {
      const ref = captureBatch();
      manager = new SqsManager(makeRegistry({ concurrency: 2 }), new SqsExceptionHandler());

      const handle1 = jest.fn().mockResolvedValue(undefined);
      const handle2 = jest.fn().mockResolvedValue(undefined);
      manager.register(makeHandlerOpts({ target: { handle: handle1 }, methodName: 'handle' }));
      manager.register(makeHandlerOpts({ target: { handle: handle2 }, methodName: 'handle' }));

      await ref.handler!([{ Body: '{}' }, { Body: '{}' }]);
      expect(handle1).toHaveBeenCalledTimes(2);
      expect(handle2).toHaveBeenCalledTimes(2);
    });

    it('throws a descriptive error when concurrency is 0', () => {
      manager = new SqsManager(makeRegistry({ concurrency: 0 }), new SqsExceptionHandler());
      expect(() => manager.register(makeHandlerOpts())).toThrow(
        'Queue "orders": concurrency must be a positive integer, got 0',
      );
    });

    it('throws a descriptive error when concurrency is negative', () => {
      manager = new SqsManager(makeRegistry({ concurrency: -1 }), new SqsExceptionHandler());
      expect(() => manager.register(makeHandlerOpts())).toThrow(
        'Queue "orders": concurrency must be a positive integer, got -1',
      );
    });
  });

  describe('onModuleDestroy', () => {
    it('stops all consumers', async () => {
      manager.register(makeHandlerOpts());
      await manager.onModuleDestroy();
      expect(mockStop).toHaveBeenCalledTimes(1);
    });

    it('returns immediately when there are no in-flight batches', async () => {
      manager.register(makeHandlerOpts());
      await expect(manager.onModuleDestroy()).resolves.toBeUndefined();
    });

    it('waits for in-flight batches before returning', async () => {
      const ref = captureBatch();
      let batchResolved = false;
      const handle = jest.fn().mockImplementation(
        () =>
          new Promise<void>((resolve) =>
            setTimeout(() => {
              batchResolved = true;
              resolve();
            }, 20),
          ),
      );
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      const batchPromise = ref.handler!([{ Body: '{}' }]);
      await new Promise<void>((r) => setTimeout(r, 5));
      await manager.onModuleDestroy();

      expect(batchResolved).toBe(true);
      await batchPromise;
    });

    it('exits after SQS_SHUTDOWN_TIMEOUT_MS even with pending batches', async () => {
      process.env['SQS_SHUTDOWN_TIMEOUT_MS'] = '50';
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(() => new Promise<void>((resolve) => setTimeout(resolve, 500)));
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      void ref.handler!([{ Body: '{}' }]);
      await new Promise<void>((r) => setTimeout(r, 5));
      await expect(manager.onModuleDestroy()).resolves.toBeUndefined();
      delete process.env['SQS_SHUTDOWN_TIMEOUT_MS'];
    });
  });

  describe('@Ack() param injection', () => {
    it('injects SqsAckRef into ack-typed params', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({
        target: { handle },
        paramsMeta: [{ index: 0, type: 'ack', pipes: [] }],
      });
      const message: Message = { Body: '{}', ReceiptHandle: 'rh-test' };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      const { SqsAckRef } = jest.requireActual<typeof import('../../src/sqs.ack')>(
        '../../src/sqs.ack',
      );
      expect(handle).toHaveBeenCalledWith(expect.any(SqsAckRef));
    });

    it('nacked message is not acked via DeleteMessageCommand', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(async (ack: import('../../src/sqs.ack').SqsAckRef) => {
          await ack.nack();
        });
      manager.register(
        makeHandlerOpts({
          target: { handle },
          methodName: 'handle',
          paramsMeta: [{ index: 0, type: 'ack', pipes: [] }],
        }),
      );

      const messages: Message[] = [{ MessageId: '1', Body: '{}', ReceiptHandle: 'rh-1' }];
      await ref.handler!(messages);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(0);
    });
  });

  describe('getStatus()', () => {
    it('returns running status for registered consumers', () => {
      manager.register(makeHandlerOpts());
      const statuses = manager.getStatus();
      expect(statuses).toHaveLength(1);
      expect(statuses[0].queueName).toBe('orders');
    });

    it('returns empty array when no consumers are registered', () => {
      expect(manager.getStatus()).toEqual([]);
    });
  });

  describe('registerBatch', () => {
    it('throws SqsQueueNotFoundException when queue is not in registry', () => {
      expect(() => manager.registerBatch(makeBatchHandlerOpts({ queueName: 'missing' }))).toThrow(
        SqsQueueNotFoundException,
      );
      expect(() => manager.registerBatch(makeBatchHandlerOpts({ queueName: 'missing' }))).toThrow(
        'missing',
      );
    });

    it('calls Consumer.create with queue options and starts the consumer', () => {
      manager.registerBatch(makeBatchHandlerOpts());
      expect(Consumer.create).toHaveBeenCalledWith(
        expect.objectContaining({ queueUrl: 'https://sqs/orders' }),
      );
      expect(mockStart).toHaveBeenCalledTimes(1);
    });

    it('passes shouldDeleteMessages: false to Consumer.create', () => {
      manager.registerBatch(makeBatchHandlerOpts());
      expect(Consumer.create).toHaveBeenCalledWith(
        expect.objectContaining({ shouldDeleteMessages: false }),
      );
    });

    it('skips creating a new consumer when one already exists for the queue', () => {
      manager.registerBatch(makeBatchHandlerOpts());
      manager.registerBatch(makeBatchHandlerOpts());
      expect(Consumer.create).toHaveBeenCalledTimes(1);
    });
  });

  describe('dispatchBatch', () => {
    it('passes payloads array to the handler', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeBatchHandlerOpts({
        target: { handle },
        paramsMeta: [{ index: 0, type: 'payloads', pipes: [] }],
      });
      const messages: Message[] = [{ Body: '{"x":1}' }, { Body: '{"x":2}' }];
      await manager.dispatchBatch(messages, opts, 'https://sqs/orders');
      expect(handle).toHaveBeenCalledWith([{ x: 1 }, { x: 2 }]);
    });

    it('passes acks array with same length as messages', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeBatchHandlerOpts({
        target: { handle },
        paramsMeta: [
          { index: 0, type: 'payloads', pipes: [] },
          { index: 1, type: 'acks', pipes: [] },
        ],
      });
      const messages: Message[] = [
        { Body: '{}', ReceiptHandle: 'rh-1' },
        { Body: '{}', ReceiptHandle: 'rh-2' },
      ];
      await manager.dispatchBatch(messages, opts, 'https://sqs/orders');
      expect(handle).toHaveBeenCalledTimes(1);
      const [, receivedAcks] = handle.mock.calls[0] as [unknown[], unknown[]];
      expect(receivedAcks).toHaveLength(2);
    });

    it('does not re-throw when batch handler throws and no filter matches', async () => {
      const handle = jest.fn().mockRejectedValue(new Error('batch fail'));
      const opts = makeBatchHandlerOpts({ target: { handle }, filters: [] });
      const messages: Message[] = [{ Body: '{}' }];
      await expect(
        manager.dispatchBatch(messages, opts, 'https://sqs/orders'),
      ).resolves.toBeUndefined();
    });

    it('acks all non-nacked messages after successful batch handler', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeBatchHandlerOpts({ target: { handle } });
      const messages: Message[] = [
        { Body: '{}', ReceiptHandle: 'rh-1' },
        { Body: '{}', ReceiptHandle: 'rh-2' },
      ];
      await manager.dispatchBatch(messages, opts, 'https://sqs/orders');
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(2);
    });

    it('does not ack messages when batch handler throws and no filter matches', async () => {
      const handle = jest.fn().mockRejectedValue(new Error('fail'));
      const opts = makeBatchHandlerOpts({ target: { handle }, filters: [] });
      const messages: Message[] = [{ Body: '{}', ReceiptHandle: 'rh-1' }];
      await manager.dispatchBatch(messages, opts, 'https://sqs/orders');
      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(0);
    });
  });

  describe('resolveBatchArgs', () => {
    it('returns payloads as an array of parsed bodies', async () => {
      const messages: Message[] = [{ Body: '{"x":1}' }, { Body: '{"x":2}' }];
      const contexts = messages.map((m) => new SqsExecutionContext(m, 'orders', 'url'));
      const args = await manager.resolveBatchArgs(
        contexts,
        [],
        [{ index: 0, type: 'payloads', pipes: [] }],
        [],
      );
      expect(args[0]).toEqual([{ x: 1 }, { x: 2 }]);
    });

    it('returns headers array from all contexts', async () => {
      const messages: Message[] = [
        { Body: '{}', MessageAttributes: { key: { DataType: 'String', StringValue: 'v1' } } },
        { Body: '{}', MessageAttributes: { key: { DataType: 'String', StringValue: 'v2' } } },
      ];
      const contexts = messages.map((m) => new SqsExecutionContext(m, 'orders', 'url'));
      const args = await manager.resolveBatchArgs(
        contexts,
        [],
        [{ index: 0, type: 'messageAttributes', pipes: [] }],
        [],
      );
      expect(args[0]).toEqual([{ key: 'v1' }, { key: 'v2' }]);
    });

    it('returns acks array without applying pipes', async () => {
      const pipe = { transform: jest.fn().mockImplementation((v: unknown) => v) };
      const fakeAck = {
        isNacked: false,
        isFailed: false,
      } as unknown as import('../../src/sqs.ack').SqsAckRef;
      const acks = [fakeAck];
      const args = await manager.resolveBatchArgs(
        [],
        acks,
        [{ index: 0, type: 'acks', pipes: [pipe] }],
        [pipe],
      );
      expect(args[0]).toBe(acks);
      expect(pipe.transform).not.toHaveBeenCalled();
    });

    it('returns contexts array without applying pipes', async () => {
      const pipe = { transform: jest.fn().mockImplementation((v: unknown) => v) };
      const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
      const args = await manager.resolveBatchArgs(
        [ctx],
        [],
        [{ index: 0, type: 'contexts', pipes: [pipe] }],
        [pipe],
      );
      expect(args[0]).toEqual([ctx]);
      expect(pipe.transform).not.toHaveBeenCalled();
    });

    it('applies handler-level pipes then param-level pipes to data params', async () => {
      const order: string[] = [];
      const pipeA = {
        transform: jest.fn().mockImplementation((v: unknown) => {
          order.push('A');
          return v;
        }),
      };
      const pipeB = {
        transform: jest.fn().mockImplementation((v: unknown) => {
          order.push('B');
          return v;
        }),
      };
      const ctx = new SqsExecutionContext({ Body: '{}' }, 'orders', 'url');
      await manager.resolveBatchArgs(
        [ctx],
        [],
        [{ index: 0, type: 'payloads', pipes: [pipeB] }],
        [pipeA],
      );
      expect(order).toEqual(['A', 'B']);
    });
  });

  describe('consumer event listeners', () => {
    it('registers error and processing_error listeners on the consumer in register()', () => {
      const localOn = jest.fn();
      mockConsumerCreate.mockImplementationOnce(() => ({
        start: mockStart,
        stop: mockStop,
        on: localOn,
        status: { isRunning: true },
      }));
      manager.register(makeHandlerOpts());
      expect(localOn).toHaveBeenCalledWith('error', expect.any(Function));
      expect(localOn).toHaveBeenCalledWith('processing_error', expect.any(Function));
    });

    it('registers error and processing_error listeners on the consumer in registerBatch()', () => {
      const localOn = jest.fn();
      mockConsumerCreate.mockImplementationOnce(() => ({
        start: mockStart,
        stop: mockStop,
        on: localOn,
        status: { isRunning: true },
      }));
      manager.registerBatch(makeBatchHandlerOpts());
      expect(localOn).toHaveBeenCalledWith('error', expect.any(Function));
      expect(localOn).toHaveBeenCalledWith('processing_error', expect.any(Function));
    });
  });

  describe('logging', () => {
    let warnSpy: jest.SpyInstance;
    let errorSpy: jest.SpyInstance;

    beforeEach(() => {
      warnSpy = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      errorSpy = jest.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
    });

    afterEach(() => {
      warnSpy.mockRestore();
      errorSpy.mockRestore();
    });

    const sqsLogMatcher = (overrides: Record<string, unknown> = {}) =>
      expect.objectContaining({
        message: 'Unhandled SQS exception',
        queue: 'orders',
        handlerType: 'single',
        error: expect.objectContaining({ name: expect.any(String) }),
        ...overrides,
      });

    it('logs at warn level on first attempt (receiveCount = 1)', async () => {
      const handle = jest.fn().mockRejectedValue(new Error('boom'));
      const opts = makeHandlerOpts({ target: { handle }, filters: [] });
      const message: Message = {
        Body: '{}',
        MessageId: 'msg-1',
        Attributes: { ApproximateReceiveCount: '1' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      expect(warnSpy).toHaveBeenCalledWith(sqsLogMatcher({ receiveCount: 1 }), 'SqsManager');
      const sqsErrors = errorSpy.mock.calls.filter(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          (c[0] as Record<string, unknown>).message === 'Unhandled SQS exception',
      );
      expect(sqsErrors).toHaveLength(0);
    });

    it('logs at error level on subsequent attempts (receiveCount > 1)', async () => {
      const handle = jest.fn().mockRejectedValue(new Error('boom'));
      const opts = makeHandlerOpts({ target: { handle }, filters: [] });
      const message: Message = {
        Body: '{}',
        MessageId: 'msg-1',
        Attributes: { ApproximateReceiveCount: '3' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      expect(errorSpy).toHaveBeenCalledWith(sqsLogMatcher({ receiveCount: 3 }), 'SqsManager');
      expect(warnSpy).not.toHaveBeenCalled();
    });

    it('SqsLogContext object contains all required fields', async () => {
      const err = new Error('structured error');
      const handle = jest.fn().mockRejectedValue(err);
      const opts = makeHandlerOpts({ target: { handle }, filters: [] });
      const message: Message = {
        Body: '{}',
        MessageId: 'abc-123',
        Attributes: { ApproximateReceiveCount: '1' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'Unhandled SQS exception',
          queue: 'orders',
          messageId: 'abc-123',
          receiveCount: 1,
          handlerType: 'single',
          error: expect.objectContaining({
            name: 'Error',
            message: 'structured error',
            stack: expect.stringContaining('Error: structured error'),
          }),
        }),
        'SqsManager',
      );
    });

    it('does not log unhandled-exception warn/error when filter handles the exception', async () => {
      class AppError extends Error {}
      const catchFn = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({
        target: { handle: jest.fn().mockRejectedValue(new AppError('handled')) },
        filters: [{ func: catchFn, exceptionMetatypes: [AppError] }],
      });
      const message: Message = {
        Body: '{}',
        Attributes: { ApproximateReceiveCount: '1' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      const sqsLogs = [
        ...warnSpy.mock.calls.filter(
          (c) =>
            typeof c[0] === 'object' &&
            c[0] !== null &&
            (c[0] as Record<string, unknown>).message === 'Unhandled SQS exception',
        ),
        ...errorSpy.mock.calls.filter(
          (c) =>
            typeof c[0] === 'object' &&
            c[0] !== null &&
            (c[0] as Record<string, unknown>).message === 'Unhandled SQS exception',
        ),
      ];
      expect(sqsLogs).toHaveLength(0);
    });

    it('still logs handler warn when captureException throws', async () => {
      const obs = {
        captureException: jest.fn().mockImplementation(() => {
          throw new Error('obs failed');
        }),
      };
      manager = new SqsManager(makeRegistry(), new SqsExceptionHandler(), obs);

      const handle = jest.fn().mockRejectedValue(new Error('handler boom'));
      const opts = makeHandlerOpts({ target: { handle }, filters: [] });
      const message: Message = {
        Body: '{}',
        Attributes: { ApproximateReceiveCount: '1' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      expect(warnSpy).toHaveBeenCalledWith(sqsLogMatcher(), 'SqsManager');
    });

    it('dispatchBatch logs one SqsLogContext entry per message', async () => {
      const handle = jest.fn().mockRejectedValue(new Error('batch fail'));
      const opts = makeBatchHandlerOpts({ target: { handle }, filters: [] });
      const messages: Message[] = [
        { Body: '{}', MessageId: 'id-1', Attributes: { ApproximateReceiveCount: '1' } },
        { Body: '{}', MessageId: 'id-2', Attributes: { ApproximateReceiveCount: '1' } },
        { Body: '{}', MessageId: 'id-3', Attributes: { ApproximateReceiveCount: '1' } },
      ];
      await manager.dispatchBatch(messages, opts, 'https://sqs/orders');
      const sqsWarnCalls = warnSpy.mock.calls.filter(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          (c[0] as Record<string, unknown>).message === 'Unhandled SQS exception',
      );
      expect(sqsWarnCalls).toHaveLength(3);
      const loggedIds = sqsWarnCalls.map((c) => (c[0] as Record<string, unknown>).messageId);
      expect(loggedIds).toContain('id-1');
      expect(loggedIds).toContain('id-2');
      expect(loggedIds).toContain('id-3');
    });

    it('consumer error event logs structured object', () => {
      const localOn = jest.fn();
      mockConsumerCreate.mockImplementationOnce(() => ({
        start: mockStart,
        stop: mockStop,
        on: localOn,
        status: { isRunning: true },
      }));
      manager.register(makeHandlerOpts());

      const [[, errorListener], [, processingListener]] = localOn.mock.calls as [
        [string, (err: Error) => void],
        [string, (err: Error, msg: Message) => void],
      ];

      const infraErr = new Error('timeout');
      infraErr.name = 'TimeoutError';
      errorListener(infraErr);
      expect(errorSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS infrastructure error',
          queue: 'orders',
          error: expect.objectContaining({ name: 'TimeoutError', message: 'timeout' }),
        }),
        'SqsManager',
      );

      const processingErr = new Error('parse fail');
      processingListener(processingErr, { MessageId: 'msg-xyz', Body: '{}' });
      expect(errorSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS processing error',
          queue: 'orders',
          messageId: 'msg-xyz',
          error: expect.objectContaining({ message: 'parse fail' }),
        }),
        'SqsManager',
      );
    });
  });

  describe('createAckRef listeners', () => {
    let debugSpy: jest.SpyInstance;
    let warnSpy: jest.SpyInstance;

    beforeEach(() => {
      debugSpy = jest.spyOn(Logger.prototype, 'debug').mockImplementation(() => undefined);
      warnSpy = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    });

    afterEach(() => {
      debugSpy.mockRestore();
      warnSpy.mockRestore();
    });

    it('registers listeners for "ack" and "nack" on the created ref', async () => {
      const ref = captureBatch();
      manager.register(makeHandlerOpts());

      const message: Message = { Body: '{}', MessageId: 'msg-abc', ReceiptHandle: 'rh-abc' };
      await ref.handler!([message]);

      const ackLog = debugSpy.mock.calls.find(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          (c[0] as Record<string, unknown>).message === 'SQS message acked',
      );
      expect(ackLog).toBeDefined();
    });

    it('"ack" event → logger.debug with message "SQS message acked"', async () => {
      const ref = captureBatch();
      manager.register(makeHandlerOpts());

      const message: Message = { Body: '{}', MessageId: 'msg-1', ReceiptHandle: 'rh-1' };
      await ref.handler!([message]);

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS message acked', queue: 'orders' }),
        'SqsManager',
      );
    });

    it('"nack" event → logger.debug with message "SQS message nacked"', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(async (ack: import('../../src/sqs.ack').SqsAckRef) => {
          await ack.nack();
        });
      manager.register(
        makeHandlerOpts({
          target: { handle },
          paramsMeta: [{ index: 0, type: 'ack', pipes: [] }],
        }),
      );

      const message: Message = { Body: '{}', MessageId: 'msg-2', ReceiptHandle: 'rh-2' };
      await ref.handler!([message]);

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS message nacked', queue: 'orders' }),
        'SqsManager',
      );
    });

    it('handleMessageBatch logs "SQS batch received" with count before dispatching', async () => {
      const ref = captureBatch();
      manager.register(makeHandlerOpts());

      const messages: Message[] = [
        { Body: '{}', MessageId: 'a', ReceiptHandle: 'rh-a' },
        { Body: '{}', MessageId: 'b', ReceiptHandle: 'rh-b' },
        { Body: '{}', MessageId: 'c', ReceiptHandle: 'rh-c' },
      ];
      await ref.handler!(messages);

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS batch received', queue: 'orders', count: 3 }),
        'SqsManager',
      );
    });

    it('dispatchBatch with 3 messages creates 3 SqsAckRefs each with own listeners', async () => {
      const ref = captureBatch();
      const handle = jest.fn().mockResolvedValue(undefined);
      manager.registerBatch(
        makeBatchHandlerOpts({
          target: { handle },
          paramsMeta: [{ index: 0, type: 'acks', pipes: [] }],
        }),
      );

      const messages: Message[] = [
        { Body: '{}', MessageId: 'x1', ReceiptHandle: 'rh-x1' },
        { Body: '{}', MessageId: 'x2', ReceiptHandle: 'rh-x2' },
        { Body: '{}', MessageId: 'x3', ReceiptHandle: 'rh-x3' },
      ];
      await ref.handler!(messages);

      const [receivedAcks] = handle.mock.calls[0] as [
        import('../../src/sqs.ack').SqsAckRef[],
      ];
      expect(receivedAcks).toHaveLength(3);
      // each ackRef should have listeners registered (at least one for 'ack')
      for (const ackRef of receivedAcks) {
        expect(ackRef.listenerCount('ack')).toBeGreaterThan(0);
      }
    });

    it('"duplicate-ack" event → logger.warn with "SQS ack called after message already handled"', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(async (ack: import('../../src/sqs.ack').SqsAckRef) => {
          await ack.ack();
          await ack.ack(); // duplicate
        });
      manager.register(
        makeHandlerOpts({
          target: { handle },
          paramsMeta: [{ index: 0, type: 'ack', pipes: [] }],
        }),
      );

      const message: Message = { Body: '{}', MessageId: 'dup-msg', ReceiptHandle: 'rh-dup' };
      await ref.handler!([message]);

      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS ack called after message already handled — possible handler bug',
          method: 'ack',
        }),
        'SqsManager',
      );
    });

    it('"duplicate nack after ack" → logger.warn with method: "nack"', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(async (ack: import('../../src/sqs.ack').SqsAckRef) => {
          await ack.ack();
          await ack.nack(); // duplicate
        });
      manager.register(
        makeHandlerOpts({
          target: { handle },
          paramsMeta: [{ index: 0, type: 'ack', pipes: [] }],
        }),
      );

      await ref.handler!([{ Body: '{}', MessageId: 'dup-2', ReceiptHandle: 'rh-dup-2' }]);

      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({ method: 'nack' }),
        'SqsManager',
      );
    });

    it('duplicate-ack does not propagate as dispatch error — dispatch resolves normally', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(async (ack: import('../../src/sqs.ack').SqsAckRef) => {
          await ack.ack();
          await ack.ack(); // duplicate
        });
      manager.register(
        makeHandlerOpts({
          target: { handle },
          paramsMeta: [{ index: 0, type: 'ack', pipes: [] }],
        }),
      );

      await expect(
        ref.handler!([{ Body: '{}', MessageId: 'dup-4', ReceiptHandle: 'rh-dup-4' }]),
      ).resolves.toBeUndefined();
    });
  });

  describe('DLQ threshold warning', () => {
    let warnSpy: jest.SpyInstance;

    beforeEach(() => {
      warnSpy = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    });

    afterEach(() => {
      warnSpy.mockRestore();
    });

    it('emits warn when receiveCount >= maxReceiveCount - 1', async () => {
      manager = new SqsManager(makeRegistry({ maxReceiveCount: 5 }), new SqsExceptionHandler());
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      const message: Message = {
        Body: '{}',
        MessageId: 'dlq-msg',
        Attributes: { ApproximateReceiveCount: '4' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS message approaching DLQ threshold',
          queue: 'orders',
          receiveCount: 4,
          maxReceiveCount: 5,
        }),
        'SqsManager',
      );
    });

    it('does not warn when receiveCount < maxReceiveCount - 1', async () => {
      manager = new SqsManager(makeRegistry({ maxReceiveCount: 5 }), new SqsExceptionHandler());
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      const message: Message = {
        Body: '{}',
        Attributes: { ApproximateReceiveCount: '2' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      const dlqWarnings = warnSpy.mock.calls.filter(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          (c[0] as Record<string, unknown>).message === 'SQS message approaching DLQ threshold',
      );
      expect(dlqWarnings).toHaveLength(0);
    });

    it('does not warn when maxReceiveCount is omitted', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      const message: Message = {
        Body: '{}',
        Attributes: { ApproximateReceiveCount: '99' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      const dlqWarnings = warnSpy.mock.calls.filter(
        (c) =>
          typeof c[0] === 'object' &&
          c[0] !== null &&
          (c[0] as Record<string, unknown>).message === 'SQS message approaching DLQ threshold',
      );
      expect(dlqWarnings).toHaveLength(0);
    });
  });

  describe('registerBatch ACK flow', () => {
    it('sends DeleteMessageCommand for all messages when batch handler succeeds', async () => {
      const ref = captureBatch();
      const handle = jest.fn().mockResolvedValue(undefined);
      manager.registerBatch(makeBatchHandlerOpts({ target: { handle }, methodName: 'handle' }));

      const messages: Message[] = [
        { MessageId: '1', Body: '{}', ReceiptHandle: 'rh-1' },
        { MessageId: '2', Body: '{}', ReceiptHandle: 'rh-2' },
      ];
      await ref.handler!(messages);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(2);
    });

    it('does not send DeleteMessageCommand for nacked messages', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(async (acks: import('../../src/sqs.ack').SqsAckRef[]) => {
          await acks[0]!.nack();
        });
      manager.registerBatch(
        makeBatchHandlerOpts({
          target: { handle },
          methodName: 'handle',
          paramsMeta: [{ index: 0, type: 'acks', pipes: [] }],
        }),
      );

      const messages: Message[] = [
        { MessageId: '1', Body: '{}', ReceiptHandle: 'rh-1' },
        { MessageId: '2', Body: '{}', ReceiptHandle: 'rh-2' },
      ];
      await ref.handler!(messages);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(1);
    });

    it('does not send DeleteMessageCommand when the batch handler throws', async () => {
      const ref = captureBatch();
      const handle = jest.fn().mockRejectedValue(new Error('kaboom'));
      manager.registerBatch(makeBatchHandlerOpts({ target: { handle }, methodName: 'handle' }));

      const messages: Message[] = [{ Body: '{}' }, { Body: '{}' }];
      await ref.handler!(messages);

      const deleteCalls = mockSend.mock.calls.filter((c) => c[0] instanceof DeleteMessageCommand);
      expect(deleteCalls).toHaveLength(0);
    });
  });

  describe('CLS integration', () => {
    it('invokes fn directly when cls is not provided (no CLS configured)', async () => {
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      await manager.dispatch({ Body: '{}', MessageId: 'msg-1' }, opts, 'https://sqs/orders');
      expect(handle).toHaveBeenCalledTimes(1);
    });

    it('invokes fn directly when cls.enabled is false', async () => {
      const cls = makeClsService();
      manager = new SqsManager(
        makeRegistry({}, { cls: { enabled: false } }),
        new SqsExceptionHandler(),
        undefined,
        cls,
      );
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      await manager.dispatch({ Body: '{}', MessageId: 'msg-1' }, opts, 'https://sqs/orders');
      expect(cls.run).not.toHaveBeenCalled();
      expect(handle).toHaveBeenCalledTimes(1);
    });

    it('calls cls.run when cls.enabled is true', async () => {
      const cls = makeClsService();
      manager = new SqsManager(
        makeRegistry({}, { cls: { enabled: true } }),
        new SqsExceptionHandler(),
        undefined,
        cls,
      );
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      await manager.dispatch({ Body: '{}', MessageId: 'msg-1' }, opts, 'https://sqs/orders');
      expect(cls.run).toHaveBeenCalledTimes(1);
    });

    it('sets requestId to MessageId when correlationId is "messageId" (default)', async () => {
      const cls = makeClsService();
      manager = new SqsManager(
        makeRegistry({}, { cls: { enabled: true, correlationId: 'messageId' } }),
        new SqsExceptionHandler(),
        undefined,
        cls,
      );
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      await manager.dispatch({ Body: '{}', MessageId: 'stable-id' }, opts, 'https://sqs/orders');
      expect(cls.set).toHaveBeenCalledWith('requestId', 'stable-id');
    });

    it('sets requestId to a uuid when correlationId is "uuid"', async () => {
      const cls = makeClsService();
      manager = new SqsManager(
        makeRegistry({}, { cls: { enabled: true, correlationId: 'uuid' } }),
        new SqsExceptionHandler(),
        undefined,
        cls,
      );
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      await manager.dispatch({ Body: '{}', MessageId: 'stable-id' }, opts, 'https://sqs/orders');
      const setCall = (cls.set as jest.Mock).mock.calls.find(
        (c: [string, unknown]) => c[0] === 'requestId',
      );
      expect(setCall).toBeDefined();
      expect(typeof setCall![1]).toBe('string');
      expect(setCall![1]).not.toBe('stable-id');
    });

    it('sets all required CLS keys for single dispatch', async () => {
      const cls = makeClsService();
      manager = new SqsManager(
        makeRegistry({}, { cls: { enabled: true } }),
        new SqsExceptionHandler(),
        undefined,
        cls,
      );
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      const message: Message = {
        Body: '{}',
        MessageId: 'msg-abc',
        Attributes: { ApproximateReceiveCount: '2' },
      };
      await manager.dispatch(message, opts, 'https://sqs/orders');
      const setCalls = new Map(
        (cls.set as jest.Mock).mock.calls.map(([k, v]: [string, unknown]) => [k, v]),
      );
      expect(setCalls.get('sqsQueue')).toBe('orders');
      expect(setCalls.get('sqsMessageId')).toBe('msg-abc');
      expect(setCalls.get('receiveCount')).toBe(2);
    });

    it('sets sqsBatchMessageIds for batch dispatch', async () => {
      const cls = makeClsService();
      manager = new SqsManager(
        makeRegistry({}, { cls: { enabled: true } }),
        new SqsExceptionHandler(),
        undefined,
        cls,
      );
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeBatchHandlerOpts({ target: { handle } });
      const messages: Message[] = [
        { Body: '{}', MessageId: 'id-1', ReceiptHandle: 'rh-1' },
        { Body: '{}', MessageId: 'id-2', ReceiptHandle: 'rh-2' },
      ];
      await manager.dispatchBatch(messages, opts, 'https://sqs/orders');
      const setCalls = new Map(
        (cls.set as jest.Mock).mock.calls.map(([k, v]: [string, unknown]) => [k, v]),
      );
      expect(setCalls.get('sqsBatchMessageIds')).toEqual(['id-1', 'id-2']);
    });

    it('handler still runs when cls is null', async () => {
      manager = new SqsManager(
        makeRegistry({}, { cls: { enabled: true } }),
        new SqsExceptionHandler(),
        undefined,
        null,
      );
      const handle = jest.fn().mockResolvedValue(undefined);
      const opts = makeHandlerOpts({ target: { handle } });
      await manager.dispatch({ Body: '{}', MessageId: 'msg-1' }, opts, 'https://sqs/orders');
      expect(handle).toHaveBeenCalledTimes(1);
    });

    describe('requestId propagation', () => {
      it('uses propagated x-request-id from MessageAttributes as requestId', async () => {
        const cls = makeClsService();
        manager = new SqsManager(
          makeRegistry({}, { cls: { enabled: true } }),
          new SqsExceptionHandler(),
          undefined,
          cls,
        );
        const message: Message = {
          Body: '{}',
          MessageId: 'msg-123',
          MessageAttributes: {
            [SQS_CORRELATION_ID_ATTRIBUTE]: {
              DataType: 'String',
              StringValue: 'propagated-id-abc',
            },
          },
        };
        await manager.dispatch(message, makeHandlerOpts(), 'https://sqs/orders');
        expect(cls.set).toHaveBeenCalledWith('requestId', 'propagated-id-abc');
      });

      it('sets correlationSource to "propagated" when x-request-id is in MessageAttributes', async () => {
        const cls = makeClsService();
        manager = new SqsManager(
          makeRegistry({}, { cls: { enabled: true } }),
          new SqsExceptionHandler(),
          undefined,
          cls,
        );
        const message: Message = {
          Body: '{}',
          MessageId: 'msg-123',
          MessageAttributes: {
            [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'propagated-id' },
          },
        };
        await manager.dispatch(message, makeHandlerOpts(), 'https://sqs/orders');
        expect(cls.set).toHaveBeenCalledWith('correlationSource', 'propagated');
      });

      it('sets correlationSource to "generated" when no x-request-id in MessageAttributes', async () => {
        const cls = makeClsService();
        manager = new SqsManager(
          makeRegistry({}, { cls: { enabled: true } }),
          new SqsExceptionHandler(),
          undefined,
          cls,
        );
        await manager.dispatch(
          { Body: '{}', MessageId: 'msg-123' },
          makeHandlerOpts(),
          'https://sqs/orders',
        );
        expect(cls.set).toHaveBeenCalledWith('correlationSource', 'generated');
      });

      it('propagated x-request-id takes precedence over uuid correlationId setting', async () => {
        const cls = makeClsService();
        manager = new SqsManager(
          makeRegistry({}, { cls: { enabled: true, correlationId: 'uuid' } }),
          new SqsExceptionHandler(),
          undefined,
          cls,
        );
        const message: Message = {
          Body: '{}',
          MessageId: 'msg-123',
          MessageAttributes: {
            [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'http-request-id' },
          },
        };
        await manager.dispatch(message, makeHandlerOpts(), 'https://sqs/orders');
        expect(cls.set).toHaveBeenCalledWith('requestId', 'http-request-id');
        expect(cls.set).toHaveBeenCalledWith('correlationSource', 'propagated');
      });

      it('falls back to messageId (generated) when no x-request-id propagated', async () => {
        const cls = makeClsService();
        manager = new SqsManager(
          makeRegistry({}, { cls: { enabled: true, correlationId: 'messageId' } }),
          new SqsExceptionHandler(),
          undefined,
          cls,
        );
        await manager.dispatch(
          { Body: '{}', MessageId: 'fallback-id' },
          makeHandlerOpts(),
          'https://sqs/orders',
        );
        expect(cls.set).toHaveBeenCalledWith('requestId', 'fallback-id');
        expect(cls.set).toHaveBeenCalledWith('correlationSource', 'generated');
      });

      it('correlationSource is not set when CLS is disabled', async () => {
        const cls = makeClsService();
        manager = new SqsManager(
          makeRegistry({}, { cls: { enabled: false } }),
          new SqsExceptionHandler(),
          undefined,
          cls,
        );
        await manager.dispatch(
          { Body: '{}', MessageId: 'msg-1' },
          makeHandlerOpts(),
          'https://sqs/orders',
        );
        expect(cls.set).not.toHaveBeenCalled();
      });
    });
  });

  describe('debug logging — lifecycle', () => {
    let debugSpy: jest.SpyInstance;
    let warnSpy: jest.SpyInstance;

    beforeEach(() => {
      debugSpy = jest.spyOn(Logger.prototype, 'debug').mockImplementation(() => undefined);
      warnSpy = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    });

    afterEach(() => {
      debugSpy.mockRestore();
      warnSpy.mockRestore();
    });

    it('logs "SQS consumer started" after register() with all config fields', () => {
      manager.register(makeHandlerOpts());
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'SQS consumer started',
          queue: 'orders',
          queueUrl: 'https://sqs/orders',
          handlerType: 'single',
        }),
        'SqsManager',
      );
    });

    it('logs concurrency as "unlimited" when not set in register()', () => {
      manager.register(makeHandlerOpts());
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ concurrency: 'unlimited' }),
        'SqsManager',
      );
    });

    it('logs numeric concurrency when set in register()', () => {
      manager = new SqsManager(makeRegistry({ concurrency: 3 }), new SqsExceptionHandler());
      manager.register(makeHandlerOpts());
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ concurrency: 3 }),
        'SqsManager',
      );
    });

    it('logs "SQS consumer started" with handlerType "batch" after registerBatch()', () => {
      manager.registerBatch(makeBatchHandlerOpts());
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS consumer started', handlerType: 'batch' }),
        'SqsManager',
      );
    });

    it('logs "SQS consumer stopped" for each consumer on onModuleDestroy()', async () => {
      manager.register(makeHandlerOpts());
      await manager.onModuleDestroy();
      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'SQS consumer stopped', queue: 'orders' }),
        'SqsManager',
      );
    });

    it('logs "Waiting for in-flight batches" before drain', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(() => new Promise<void>((r) => setTimeout(r, 30)));
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      void ref.handler!([{ Body: '{}' }]);
      await new Promise<void>((r) => setTimeout(r, 5));
      await manager.onModuleDestroy();

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'Waiting for in-flight batches to finish',
          pendingBatches: 1,
        }),
        'SqsManager',
      );
    });

    it('logs "Graceful shutdown complete" when drain finishes before timeout', async () => {
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(() => new Promise<void>((r) => setTimeout(r, 30)));
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      void ref.handler!([{ Body: '{}' }]);
      await new Promise<void>((r) => setTimeout(r, 5));
      await manager.onModuleDestroy();

      expect(debugSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'Graceful shutdown complete — all in-flight batches finished',
        }),
        'SqsManager',
      );
    });

    it('logs timeout warn when SQS_SHUTDOWN_TIMEOUT_MS is exceeded', async () => {
      process.env['SQS_SHUTDOWN_TIMEOUT_MS'] = '50';
      const ref = captureBatch();
      const handle = jest
        .fn()
        .mockImplementation(() => new Promise<void>((r) => setTimeout(r, 500)));
      manager.register(makeHandlerOpts({ target: { handle }, methodName: 'handle' }));

      void ref.handler!([{ Body: '{}' }]);
      await new Promise<void>((r) => setTimeout(r, 5));
      await manager.onModuleDestroy();

      expect(warnSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'Graceful shutdown timeout reached — some batches may not have finished',
          timeoutMs: 50,
          pendingBatches: 1,
        }),
        'SqsManager',
      );
      delete process.env['SQS_SHUTDOWN_TIMEOUT_MS'];
    });
  });
});
