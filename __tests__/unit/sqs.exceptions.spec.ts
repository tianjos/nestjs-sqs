import {
  SqsMessageValidationException,
  SqsQueueNotFoundException,
} from '../../src/sqs.exceptions';

describe('SqsQueueNotFoundException', () => {
  it('message contains queueName and context', () => {
    const err = new SqsQueueNotFoundException('orders-queue', 'SqsManager.register');
    expect(err.message).toContain('orders-queue');
    expect(err.message).toContain('SqsManager.register');
    expect(err.message).toContain('forFeature');
  });

  it('name is SqsQueueNotFoundException', () => {
    const err = new SqsQueueNotFoundException('orders-queue', 'SqsManager.register');
    expect(err.name).toBe('SqsQueueNotFoundException');
  });

  it('is instance of Error', () => {
    expect(new SqsQueueNotFoundException('q', 'ctx')).toBeInstanceOf(Error);
  });
});

describe('SqsMessageValidationException', () => {
  it('message and details are set correctly', () => {
    const err = new SqsMessageValidationException('invalid', { field: 'orderId' });
    expect(err.message).toBe('invalid');
    expect(err.details).toEqual({ field: 'orderId' });
  });

  it('details is optional', () => {
    const err = new SqsMessageValidationException('invalid');
    expect(err.details).toBeUndefined();
  });

  it('name is SqsMessageValidationException', () => {
    expect(new SqsMessageValidationException('msg').name).toBe('SqsMessageValidationException');
  });
});
