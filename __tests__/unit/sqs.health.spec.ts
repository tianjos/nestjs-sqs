import { HealthCheckError, type HealthIndicatorService } from '@nestjs/terminus';

import { SqsHealthIndicator } from '../../src/sqs.health';
import type { SqsConsumerStatus } from '../../src/sqs.interfaces';
import { SqsManager } from '../../src/sqs.manager';

const makeManager = (statuses: SqsConsumerStatus[]): Pick<SqsManager, 'getStatus'> => ({
  getStatus: jest.fn().mockReturnValue(statuses),
});

const makeHealthSvc = () => {
  const up = jest.fn().mockImplementation((data: Record<string, unknown>) => ({
    sqs: { status: 'up', ...data },
  }));
  const down = jest.fn().mockImplementation((data: Record<string, unknown>) => {
    throw new HealthCheckError('SQS check failed', { sqs: { status: 'down', ...data } });
  });
  return { check: jest.fn().mockReturnValue({ up, down }), up, down };
};

type MockHealthSvc = ReturnType<typeof makeHealthSvc>;

const makeIndicator = (statuses: SqsConsumerStatus[], svc: MockHealthSvc) =>
  new SqsHealthIndicator(
    makeManager(statuses) as SqsManager,
    svc as unknown as HealthIndicatorService,
  );

describe('SqsHealthIndicator', () => {
  let svc: MockHealthSvc;

  beforeEach(() => {
    svc = makeHealthSvc();
  });

  it('returns healthy result when all consumers are running', () => {
    const indicator = makeIndicator([{ queueName: 'orders', isRunning: true, isIdle: true }], svc);
    const result = indicator.check('sqs');
    expect(result).toMatchObject({ sqs: { status: 'up' } });
  });

  it('calls indicator.up() with per-consumer details', () => {
    const indicator = makeIndicator(
      [
        { queueName: 'orders', isRunning: true, isIdle: false },
        { queueName: 'notifications', isRunning: true, isIdle: true },
      ],
      svc,
    );
    indicator.check('sqs');
    expect(svc.up).toHaveBeenCalledWith(
      expect.objectContaining({
        consumers: [
          { queue: 'orders', running: true, idle: false },
          { queue: 'notifications', running: true, idle: true },
        ],
      }),
    );
  });

  it('throws HealthCheckError when at least one consumer is not running', () => {
    const indicator = makeIndicator([{ queueName: 'orders', isRunning: false, isIdle: true }], svc);
    expect(() => indicator.check('sqs')).toThrow(HealthCheckError);
  });

  it('calls indicator.down() with stoppedQueues when consumers are not running', () => {
    const indicator = makeIndicator(
      [
        { queueName: 'orders', isRunning: false, isIdle: true },
        { queueName: 'notifications', isRunning: false, isIdle: true },
      ],
      svc,
    );
    expect(() => indicator.check('sqs')).toThrow(HealthCheckError);
    expect(svc.down).toHaveBeenCalledWith(
      expect.objectContaining({
        stoppedQueues: expect.arrayContaining(['orders', 'notifications']),
      }),
    );
  });

  it('returns up when consumer list is empty (no queues registered)', () => {
    const indicator = makeIndicator([], svc);
    const result = indicator.check('sqs');
    expect(result).toMatchObject({ sqs: { status: 'up' } });
  });
});
