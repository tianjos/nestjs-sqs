import { SendMessageBatchCommand, SendMessageCommand } from '@aws-sdk/client-sqs';
import { ClsService } from 'nestjs-cls';

import { SQS_CORRELATION_ID_ATTRIBUTE } from '../../src/sqs.constants';
import { SqsQueueNotFoundException } from '../../src/sqs.exceptions';
import { SqsProducer } from '../../src/sqs.producer';
import { SqsRegistry } from '../../src/sqs.registry';

const makeRegistry = (): SqsRegistry => {
  const registry = new SqsRegistry();
  registry.init({ region: 'us-east-1' });
  registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });
  registry.addQueue({ name: 'notifications', queueUrl: 'https://sqs/notifications' });
  return registry;
};

const makeProducer = (): { producer: SqsProducer; sendMock: jest.Mock } => {
  const registry = makeRegistry();
  const sendMock = jest.fn().mockResolvedValue({});
  (registry.getClient().send as jest.Mock) = sendMock;
  return { producer: new SqsProducer(registry), sendMock };
};

const makeClsService = (requestId?: string): ClsService => {
  const store = new Map<string, unknown>();
  if (requestId) store.set('requestId', requestId);
  return {
    get: jest.fn().mockImplementation((key: string) => store.get(key)),
    set: jest.fn().mockImplementation((key: string, value: unknown) => store.set(key, value)),
    run: jest.fn(),
  } as unknown as ClsService;
};

const makeProducerWithCls = (
  requestId?: string,
): { producer: SqsProducer; sendMock: jest.Mock; cls: ClsService } => {
  const registry = makeRegistry();
  const sendMock = jest.fn().mockResolvedValue({});
  (registry.getClient().send as jest.Mock) = sendMock;
  const cls = makeClsService(requestId);
  return { producer: new SqsProducer(registry, cls), sendMock, cls };
};

describe('SqsProducer', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  describe('send()', () => {
    it('sends a SendMessageCommand with correct QueueUrl and serialized body', async () => {
      const { producer, sendMock } = makeProducer();
      await producer.send('orders', { orderId: '123' });

      expect(sendMock).toHaveBeenCalledTimes(1);
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd).toBeInstanceOf(SendMessageCommand);
      expect(cmd.input).toMatchObject({
        QueueUrl: 'https://sqs/orders',
        MessageBody: JSON.stringify({ orderId: '123' }),
      });
    });

    it('passes delaySeconds when provided', async () => {
      const { producer, sendMock } = makeProducer();
      await producer.send('orders', { id: 1 }, { delaySeconds: 30 });
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd.input.DelaySeconds).toBe(30);
    });

    it('passes messageGroupId and messageDeduplicationId for FIFO', async () => {
      const { producer, sendMock } = makeProducer();
      await producer.send(
        'orders',
        { id: 1 },
        {
          messageGroupId: 'grp-1',
          messageDeduplicationId: 'dedup-abc',
        },
      );
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd.input.MessageGroupId).toBe('grp-1');
      expect(cmd.input.MessageDeduplicationId).toBe('dedup-abc');
    });

    it('throws SqsQueueNotFoundException when queue is not registered', async () => {
      const { producer } = makeProducer();
      await expect(producer.send('missing-queue', {})).rejects.toThrow(SqsQueueNotFoundException);
      await expect(producer.send('missing-queue', {})).rejects.toThrow('missing-queue');
    });

    it('SqsQueueNotFoundException contains context SqsProducer.send', async () => {
      const { producer } = makeProducer();
      const err = await producer.send('unknown', {}).catch((e) => e);
      expect((err as Error).message).toContain('SqsProducer.send');
    });
  });

  describe('sendBatch()', () => {
    it('sends a SendMessageBatchCommand with correct entries', async () => {
      const { producer, sendMock } = makeProducer();
      await producer.sendBatch('orders', [
        { payload: { id: 1 } },
        { payload: { id: 2 } },
        { payload: { id: 3 } },
      ]);

      expect(sendMock).toHaveBeenCalledTimes(1);
      const cmd = sendMock.mock.calls[0][0] as SendMessageBatchCommand;
      expect(cmd).toBeInstanceOf(SendMessageBatchCommand);
      expect(cmd.input.QueueUrl).toBe('https://sqs/orders');
      expect(cmd.input.Entries).toHaveLength(3);
      expect(cmd.input.Entries![0]).toMatchObject({ Id: '0', MessageBody: '{"id":1}' });
      expect(cmd.input.Entries![2]).toMatchObject({ Id: '2', MessageBody: '{"id":3}' });
    });

    it('throws before calling SQS when batch size exceeds 10', async () => {
      const { producer, sendMock } = makeProducer();
      const messages = Array.from({ length: 11 }, (_, i) => ({ payload: { i } }));
      await expect(producer.sendBatch('orders', messages)).rejects.toThrow(
        'SqsProducer.sendBatch: maximum 10 messages per batch (received 11)',
      );
      expect(sendMock).not.toHaveBeenCalled();
    });

    it('throws SqsQueueNotFoundException when queue is not registered', async () => {
      const { producer } = makeProducer();
      await expect(producer.sendBatch('unknown', [{ payload: {} }])).rejects.toThrow(
        SqsQueueNotFoundException,
      );
    });

    it('SqsQueueNotFoundException contains context SqsProducer.sendBatch', async () => {
      const { producer } = makeProducer();
      const err = await producer.sendBatch('unknown', [{ payload: {} }]).catch((e) => e);
      expect((err as Error).message).toContain('SqsProducer.sendBatch');
    });

    it('sends exactly 10 messages without error', async () => {
      const { producer, sendMock } = makeProducer();
      const messages = Array.from({ length: 10 }, (_, i) => ({ payload: { i } }));
      await expect(producer.sendBatch('orders', messages)).resolves.toBeUndefined();
      const cmd = sendMock.mock.calls[0][0] as SendMessageBatchCommand;
      expect(cmd.input.Entries).toHaveLength(10);
    });

    it('each entry contains x-request-id from CLS', async () => {
      const { producer, sendMock } = makeProducerWithCls('batch-request-id');
      await producer.sendBatch('orders', [{ payload: { id: 1 } }, { payload: { id: 2 } }]);
      const cmd = sendMock.mock.calls[0][0] as SendMessageBatchCommand;
      expect(cmd.input.Entries![0]!.MessageAttributes).toMatchObject({
        [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'batch-request-id' },
      });
      expect(cmd.input.Entries![1]!.MessageAttributes).toMatchObject({
        [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'batch-request-id' },
      });
    });

    it('does not add x-request-id when caller passes it explicitly in messageAttributes', async () => {
      const { producer, sendMock } = makeProducerWithCls('cls-id');
      await producer.sendBatch('orders', [
        {
          payload: { id: 1 },
          options: {
            messageAttributes: {
              [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'custom-id' },
            },
          },
        },
      ]);
      const cmd = sendMock.mock.calls[0][0] as SendMessageBatchCommand;
      expect(
        cmd.input.Entries![0]!.MessageAttributes![SQS_CORRELATION_ID_ATTRIBUTE]!.StringValue,
      ).toBe('custom-id');
    });
  });

  describe('CLS propagation', () => {
    it('send() propagates requestId from CLS as x-request-id MessageAttribute', async () => {
      const { producer, sendMock } = makeProducerWithCls('http-abc-123');
      await producer.send('orders', { id: 1 });
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd.input.MessageAttributes).toMatchObject({
        [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'http-abc-123' },
      });
    });

    it('send() without requestId in CLS does not add x-request-id', async () => {
      const { producer, sendMock } = makeProducerWithCls(); // no requestId
      await producer.send('orders', { id: 1 });
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd.input.MessageAttributes).toBeUndefined();
    });

    it('send() without CLS (null) does not add x-request-id', async () => {
      const { producer, sendMock } = makeProducer(); // cls = null
      await producer.send('orders', { id: 1 });
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd.input.MessageAttributes).toBeUndefined();
    });

    it('send() does not overwrite x-request-id when caller provides it in messageAttributes', async () => {
      const { producer, sendMock } = makeProducerWithCls('cls-id');
      await producer.send(
        'orders',
        { id: 1 },
        {
          messageAttributes: {
            [SQS_CORRELATION_ID_ATTRIBUTE]: { DataType: 'String', StringValue: 'custom-id' },
          },
        },
      );
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd.input.MessageAttributes![SQS_CORRELATION_ID_ATTRIBUTE]!.StringValue).toBe(
        'custom-id',
      );
    });

    it('send() includes both custom attributes and x-request-id', async () => {
      const { producer, sendMock } = makeProducerWithCls('req-id');
      await producer.send(
        'orders',
        { id: 1 },
        {
          messageAttributes: { 'x-trace-id': { DataType: 'String', StringValue: 'trace-xyz' } },
        },
      );
      const cmd = sendMock.mock.calls[0][0] as SendMessageCommand;
      expect(cmd.input.MessageAttributes).toMatchObject({
        'x-trace-id': { StringValue: 'trace-xyz' },
        [SQS_CORRELATION_ID_ATTRIBUTE]: { StringValue: 'req-id' },
      });
    });
  });

  describe('serialize()', () => {
    it('throws descriptive error for circular reference', async () => {
      const { producer } = makeProducer();
      // eslint-disable-next-line @typescript-eslint/no-explicit-any -- intentional for test
      const obj: any = {};
      obj.self = obj;
      await expect(producer.send('orders', obj)).rejects.toThrow(
        'SqsProducer: payload is not serializable',
      );
    });

    it('throws descriptive error for BigInt payload', async () => {
      const { producer } = makeProducer();
      await expect(producer.send('orders', BigInt(1))).rejects.toThrow(
        'SqsProducer: payload is not serializable',
      );
    });
  });

  describe('resolveQueue()', () => {
    it('throws SqsQueueNotFoundException with forFeature hint for unregistered queue', async () => {
      const { producer } = makeProducer();
      const err = await producer.send('no-such-queue', {}).catch((e) => e);
      expect(err).toBeInstanceOf(SqsQueueNotFoundException);
      expect((err as Error).message).toContain('no-such-queue');
      expect((err as Error).message).toContain('forFeature');
    });
  });
});
