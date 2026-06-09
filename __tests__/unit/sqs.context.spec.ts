import type { Message } from '@aws-sdk/client-sqs';

import type { SqsAckRef } from '../../src/sqs.ack';
import { SqsExecutionContext } from '../../src/sqs.context';
import { SqsMessageValidationException } from '../../src/sqs.exceptions';

const makeMessage = (overrides: Partial<Message> = {}): Message => ({
  MessageId: 'msg-1',
  Body: JSON.stringify({ orderId: 42 }),
  MessageAttributes: {
    traceId: { DataType: 'String', StringValue: 'abc-123' },
  },
  Attributes: {
    ApproximateReceiveCount: '1',
    SentTimestamp: '1000000000000',
  },
  ...overrides,
});

describe('SqsExecutionContext', () => {
  it('exposes queueName and queueUrl as public properties', () => {
    const ctx = new SqsExecutionContext(
      makeMessage(),
      'orders',
      'https://sqs.region.amazonaws.com/123/orders',
    );
    expect(ctx.queueName).toBe('orders');
    expect(ctx.queueUrl).toBe('https://sqs.region.amazonaws.com/123/orders');
  });

  it('exposes message as a public property', () => {
    const msg = makeMessage();
    const ctx = new SqsExecutionContext(msg, 'orders', 'url');
    expect(ctx.message).toBe(msg);
  });

  it('getAck() returns the ackRef when provided', () => {
    const fakeAck = {} as SqsAckRef;
    const ctx = new SqsExecutionContext(makeMessage(), 'orders', 'url', fakeAck);
    expect(ctx.getAck()).toBe(fakeAck);
  });

  it('getAck() returns undefined when no ackRef is provided', () => {
    const ctx = new SqsExecutionContext(makeMessage(), 'orders', 'url');
    expect(ctx.getAck()).toBeUndefined();
  });

  it('getPayload parses message body as JSON', () => {
    const ctx = new SqsExecutionContext(makeMessage(), 'orders', 'url');
    expect(ctx.getPayload<{ orderId: number }>()).toEqual({ orderId: 42 });
  });

  it('getPayload returns array for valid JSON array', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Body: '[1, 2, 3]' }), 'q', 'url');
    expect(ctx.getPayload()).toEqual([1, 2, 3]);
  });

  it('getPayload returns primitive for valid JSON primitive', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Body: '42' }), 'q', 'url');
    expect(ctx.getPayload()).toBe(42);
  });

  it('getPayload throws SqsMessageValidationException when Body is undefined', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Body: undefined }), 'q', 'url');
    expect(() => ctx.getPayload()).toThrow(SqsMessageValidationException);
    expect(() => ctx.getPayload()).toThrow('SQS message body is empty or missing');
  });

  it('getPayload throws SqsMessageValidationException when Body is empty string', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Body: '' }), 'q', 'url');
    expect(() => ctx.getPayload()).toThrow(SqsMessageValidationException);
    expect(() => ctx.getPayload()).toThrow('SQS message body is empty or missing');
  });

  it('getPayload throws SqsMessageValidationException when Body is whitespace only', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Body: '   ' }), 'q', 'url');
    expect(() => ctx.getPayload()).toThrow(SqsMessageValidationException);
    expect(() => ctx.getPayload()).toThrow('SQS message body is empty or missing');
  });

  it('getPayload throws SqsMessageValidationException on invalid JSON', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Body: '{invalid json' }), 'q', 'url');
    expect(() => ctx.getPayload()).toThrow(SqsMessageValidationException);
    expect(() => ctx.getPayload()).toThrow('not valid JSON');
  });

  it('getPayload throws SqsMessageValidationException with correct name', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Body: '' }), 'q', 'url');
    let err: unknown;
    try {
      ctx.getPayload();
    } catch (e) {
      err = e;
    }
    expect((err as SqsMessageValidationException).name).toBe('SqsMessageValidationException');
  });

  it('getPayload includes preview of invalid body in error message (max 100 chars + ellipsis)', () => {
    const longBody = 'x'.repeat(200);
    const ctx = new SqsExecutionContext(makeMessage({ Body: longBody }), 'q', 'url');
    let caughtErr: unknown;
    try {
      ctx.getPayload();
    } catch (e) {
      caughtErr = e;
    }
    expect(caughtErr).toBeInstanceOf(SqsMessageValidationException);
    expect((caughtErr as SqsMessageValidationException).message).toContain('…');
    expect((caughtErr as SqsMessageValidationException).message.length).toBeLessThan(200);
  });

  it('getMessageAttributes maps MessageAttributes string values', () => {
    const ctx = new SqsExecutionContext(makeMessage(), 'q', 'url');
    expect(ctx.getMessageAttributes()).toEqual({ traceId: 'abc-123' });
  });

  it('getMessageAttributes returns empty object when MessageAttributes is undefined', () => {
    const ctx = new SqsExecutionContext(makeMessage({ MessageAttributes: undefined }), 'q', 'url');
    expect(ctx.getMessageAttributes()).toEqual({});
  });

  it('getMessageAttributes omits attributes without StringValue', () => {
    const ctx = new SqsExecutionContext(
      makeMessage({
        MessageAttributes: {
          bin: { DataType: 'Binary', BinaryValue: new Uint8Array([1]) },
        },
      }),
      'q',
      'url',
    );
    expect(ctx.getMessageAttributes()).toEqual({});
  });

  it('getAttributes returns a copy of message Attributes', () => {
    const ctx = new SqsExecutionContext(makeMessage(), 'q', 'url');
    expect(ctx.getAttributes()).toEqual({
      ApproximateReceiveCount: '1',
      SentTimestamp: '1000000000000',
    });
  });

  it('getAttributes returns empty object when Attributes is undefined', () => {
    const ctx = new SqsExecutionContext(makeMessage({ Attributes: undefined }), 'q', 'url');
    expect(ctx.getAttributes()).toEqual({});
  });
});
