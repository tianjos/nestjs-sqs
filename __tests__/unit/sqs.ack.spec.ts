import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';

import { SqsAckRef } from '../../src/sqs.ack';

const makeClient = (): { client: SQSClient; sendMock: jest.Mock } => {
  const client = new SQSClient({ region: 'us-east-1' });
  const sendMock = jest.fn().mockResolvedValue({});
  (client.send as jest.Mock) = sendMock;
  return { client, sendMock };
};

const makeAck = (
  receiptHandle = 'rh-1',
  queueUrl = 'https://sqs/q',
): { ack: SqsAckRef; sendMock: jest.Mock } => {
  const { client, sendMock } = makeClient();
  return {
    ack: new SqsAckRef(client, queueUrl, receiptHandle, 'msg-1', 'test-queue'),
    sendMock,
  };
};

describe('SqsAckRef', () => {
  describe('ack()', () => {
    it('calls DeleteMessageCommand with correct params', async () => {
      const { ack, sendMock } = makeAck('rh-1', 'https://sqs/q');
      await ack.ack();
      expect(sendMock).toHaveBeenCalledTimes(1);
      const cmd = sendMock.mock.calls[0][0] as DeleteMessageCommand;
      expect(cmd).toBeInstanceOf(DeleteMessageCommand);
      expect(cmd.input).toMatchObject({ ReceiptHandle: 'rh-1', QueueUrl: 'https://sqs/q' });
    });

    it('second call after handled → emits "duplicate-ack" with method: "ack", does not throw', async () => {
      const { ack } = makeAck();
      await ack.ack();
      const handler = jest.fn();
      ack.on('duplicate-ack', handler);
      await expect(ack.ack()).resolves.toBeUndefined();
      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ method: 'ack' }));
    });

    it('second call does not invoke DeleteMessage again', async () => {
      const { ack, sendMock } = makeAck();
      await ack.ack();
      await ack.ack();
      expect(sendMock).toHaveBeenCalledTimes(1);
    });

    it('nack() after handled → emits "duplicate-ack" with method: "nack", does not throw', async () => {
      const { ack } = makeAck();
      await ack.ack();
      const handler = jest.fn();
      ack.on('duplicate-ack', handler);
      await expect(ack.nack()).resolves.toBeUndefined();
      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ method: 'nack' }));
    });

    it('isHandled remains true after duplicate call', async () => {
      const { ack } = makeAck();
      await ack.ack();
      await ack.ack();
      expect(ack.isHandled).toBe(true);
    });

    it('marks isHandled true after success', async () => {
      const { ack } = makeAck();
      expect(ack.isHandled).toBe(false);
      await ack.ack();
      expect(ack.isHandled).toBe(true);
    });

    it('isHandled remains false when AWS call fails', async () => {
      const { ack, sendMock } = makeAck();
      sendMock.mockRejectedValueOnce(new Error('AWS error'));
      await expect(ack.ack()).rejects.toThrow('AWS error');
      expect(ack.isHandled).toBe(false);
    });

    describe('events', () => {
      it('emits "ack" event with messageId, queueName, queueUrl after success', async () => {
        const { client } = makeClient();
        (client.send as jest.Mock) = jest.fn().mockResolvedValue({});
        const ack = new SqsAckRef(client, 'https://sqs/q', 'rh', 'msg-42', 'my-queue');
        const listener = jest.fn();
        ack.on('ack', listener);
        await ack.ack();
        expect(listener).toHaveBeenCalledWith({
          messageId: 'msg-42',
          queueName: 'my-queue',
          queueUrl: 'https://sqs/q',
        });
      });

      it('does not emit "ack" event when AWS call fails', async () => {
        const { ack, sendMock } = makeAck();
        sendMock.mockRejectedValueOnce(new Error('AWS error'));
        const listener = jest.fn();
        ack.on('ack', listener);
        await expect(ack.ack()).rejects.toThrow();
        expect(listener).not.toHaveBeenCalled();
      });
    });
  });

  describe('markFailed() / isFailed', () => {
    it('isFailed is false by default', () => {
      const { ack } = makeAck();
      expect(ack.isFailed).toBe(false);
    });

    it('isFailed is true after markFailed()', () => {
      const { ack } = makeAck();
      ack.markFailed();
      expect(ack.isFailed).toBe(true);
    });

    it('ack() is still callable after markFailed (isFailed does not block ack)', async () => {
      const { ack, sendMock } = makeAck();
      ack.markFailed();
      await ack.ack();
      // isFailed is checked by processMessage, not by ack() itself
      expect(sendMock).toHaveBeenCalledTimes(1);
    });
  });

  describe('nack()', () => {
    it('calls ChangeMessageVisibilityCommand with VisibilityTimeout=0', async () => {
      const { client, sendMock } = makeClient();
      const ack = new SqsAckRef(client, 'https://sqs/q', 'rh-abc', 'msg-1', 'test-queue');

      await ack.nack();

      expect(sendMock).toHaveBeenCalledTimes(1);
      const cmd = sendMock.mock.calls[0][0] as ChangeMessageVisibilityCommand;
      expect(cmd).toBeInstanceOf(ChangeMessageVisibilityCommand);
      expect(cmd.input).toMatchObject({ VisibilityTimeout: 0, ReceiptHandle: 'rh-abc' });
      expect(ack.isNacked).toBe(true);
    });

    it('second call after handled → emits "duplicate-ack" with method: "nack", does not throw', async () => {
      const { ack } = makeAck();
      await ack.nack();
      const handler = jest.fn();
      ack.on('duplicate-ack', handler);
      await expect(ack.nack()).resolves.toBeUndefined();
      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ method: 'nack' }));
    });

    it('second call does not invoke ChangeMessageVisibility again', async () => {
      const { ack, sendMock } = makeAck();
      await ack.nack();
      await ack.nack();
      expect(sendMock).toHaveBeenCalledTimes(1);
    });

    it('marks isHandled true after success', async () => {
      const { ack } = makeAck();
      await ack.nack();
      expect(ack.isHandled).toBe(true);
    });

    it('isHandled remains false when AWS call fails', async () => {
      const { ack, sendMock } = makeAck();
      sendMock.mockRejectedValueOnce(new Error('AWS error'));
      await expect(ack.nack()).rejects.toThrow('AWS error');
      expect(ack.isHandled).toBe(false);
    });

    describe('events', () => {
      it('emits "nack" event with correct fields after success', async () => {
        const { client } = makeClient();
        (client.send as jest.Mock) = jest.fn().mockResolvedValue({});
        const ack = new SqsAckRef(client, 'https://sqs/q', 'rh', 'msg-99', 'my-queue');
        const listener = jest.fn();
        ack.on('nack', listener);
        await ack.nack();
        expect(listener).toHaveBeenCalledWith({
          messageId: 'msg-99',
          queueName: 'my-queue',
          queueUrl: 'https://sqs/q',
        });
      });

      it('does not emit "nack" event when AWS call fails', async () => {
        const { ack, sendMock } = makeAck();
        sendMock.mockRejectedValueOnce(new Error('AWS error'));
        const listener = jest.fn();
        ack.on('nack', listener);
        await expect(ack.nack()).rejects.toThrow();
        expect(listener).not.toHaveBeenCalled();
      });
    });
  });
});
