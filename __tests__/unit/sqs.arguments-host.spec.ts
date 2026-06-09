import type { Message } from '@aws-sdk/client-sqs';

import { SqsArgumentsHost } from '../../src/sqs.arguments-host';
import { SqsExecutionContext } from '../../src/sqs.context';

const makeHost = (body = '{}'): SqsArgumentsHost => {
  const message: Message = { Body: body, MessageAttributes: {} };
  const ctx = new SqsExecutionContext(message, 'orders', 'https://sqs/orders');
  return ctx.toArgumentsHost();
};

describe('SqsArgumentsHost', () => {
  it('getType returns "sqs"', () => {
    expect(makeHost().getType()).toBe('sqs');
  });

  it('getArgs returns [payload, context]', () => {
    const host = makeHost('{"x":1}');
    const args = host.getArgs<[unknown, SqsExecutionContext]>();
    expect(args[0]).toEqual({ x: 1 });
    expect(args[1]).toBeInstanceOf(SqsExecutionContext);
  });

  it('getArgByIndex(0) returns payload', () => {
    const host = makeHost('{"id":42}');
    expect(host.getArgByIndex(0)).toEqual({ id: 42 });
  });

  it('getArgByIndex(1) returns SqsExecutionContext', () => {
    const host = makeHost();
    expect(host.getArgByIndex(1)).toBeInstanceOf(SqsExecutionContext);
  });

  describe('switchToRpc', () => {
    it('getData returns parsed payload', () => {
      const host = makeHost('{"key":"val"}');
      expect(host.switchToRpc().getData()).toEqual({ key: 'val' });
    });

    it('getContext returns SqsExecutionContext', () => {
      const host = makeHost();
      expect(host.switchToRpc().getContext()).toBeInstanceOf(SqsExecutionContext);
    });
  });

  it('switchToHttp throws a descriptive error', () => {
    expect(() => makeHost().switchToHttp()).toThrow('SqsArgumentsHost');
  });

  it('switchToWs throws a descriptive error', () => {
    expect(() => makeHost().switchToWs()).toThrow('SqsArgumentsHost');
  });
});
