jest.mock('sqs-consumer');
jest.mock('@aws-sdk/client-sqs');

import { Injectable, Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';

import { SQS_FEATURE_QUEUES } from '../../src/sqs.constants';
import { InjectableQueue } from '../../src/sqs.decorators';
import type { SqsQueue } from '../../src/sqs.interfaces';
import { SqsManager } from '../../src/sqs.manager';
import { SqsModule } from '../../src/sqs.module';
import { SqsRegistry } from '../../src/sqs.registry';

describe('SqsModule.forRoot', () => {
  it('provides SqsRegistry and SqsManager globally', async () => {
    const module = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ region: 'us-east-1' })],
    }).compile();

    expect(module.get(SqsRegistry)).toBeInstanceOf(SqsRegistry);
    expect(module.get(SqsManager)).toBeInstanceOf(SqsManager);
  });

  it('initialises registry with the provided options', async () => {
    const module = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ region: 'sa-east-1', defaultBatchSize: 5 })],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getDefaults()).toMatchObject({ region: 'sa-east-1', defaultBatchSize: 5 });
  });
});

describe('SqsModule.forRootAsync', () => {
  it('resolves factory and provides correctly', async () => {
    const module = await Test.createTestingModule({
      imports: [
        SqsModule.forRootAsync({
          useFactory: () => ({ region: 'us-west-2' }),
        }),
      ],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getDefaults().region).toBe('us-west-2');
  });

  it('resolves credentials via factory and passes them to the registry', async () => {
    const module = await Test.createTestingModule({
      imports: [
        SqsModule.forRootAsync({
          useFactory: () => ({
            region: 'us-east-1',
            credentials: { accessKeyId: 'AKID', secretAccessKey: 'SECRET' },
          }),
        }),
      ],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getDefaults().credentials).toMatchObject({
      accessKeyId: 'AKID',
      secretAccessKey: 'SECRET',
    });
  });
});

describe('SqsModule.forRoot — credentials and endpoint', () => {
  it('forRoot with credentials — SqsRegistry.init called with credentials', async () => {
    const module = await Test.createTestingModule({
      imports: [
        SqsModule.forRoot({
          region: 'us-east-1',
          credentials: { accessKeyId: 'AKID', secretAccessKey: 'SECRET' },
        }),
      ],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getDefaults().credentials).toMatchObject({
      accessKeyId: 'AKID',
      secretAccessKey: 'SECRET',
    });
  });

  it('forRoot without credentials — provider chain (no credentials in defaults)', async () => {
    const module = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ region: 'us-east-1' })],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getDefaults().credentials).toBeUndefined();
  });
});

describe('SqsModule.forFeature — empty array warning', () => {
  afterEach(() => jest.restoreAllMocks());

  it('forFeature([]) emits Logger.warn', () => {
    const warnSpy = jest.spyOn(Logger, 'warn').mockImplementation(() => undefined);
    SqsModule.forFeature([]);
    expect(warnSpy).toHaveBeenCalledWith(expect.stringContaining('empty array'), 'SqsModule');
  });

  it('forFeature with queues does not emit Logger.warn', () => {
    const warnSpy = jest.spyOn(Logger, 'warn').mockImplementation(() => undefined);
    SqsModule.forFeature([{ name: 'orders', queueUrl: 'https://sqs/orders' }]);
    expect(warnSpy).not.toHaveBeenCalled();
  });
});

describe('SqsModule.forFeature', () => {
  it('registers queues in SqsRegistry before onModuleInit runs', async () => {
    const module = await Test.createTestingModule({
      imports: [
        SqsModule.forRoot({ region: 'us-east-1' }),
        SqsModule.forFeature([{ name: 'payments', queueUrl: 'https://sqs/payments' }]),
      ],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getQueue('payments')).toMatchObject({ name: 'payments' });
  });

  it('exposes the SQS_FEATURE_QUEUES token with the static queue list', async () => {
    const module = await Test.createTestingModule({
      imports: [
        SqsModule.forRoot({ region: 'us-east-1' }),
        SqsModule.forFeature([{ name: 'invoices', queueUrl: 'https://sqs/invoices' }]),
      ],
    }).compile();

    const queues = module.get(SQS_FEATURE_QUEUES);
    expect(queues).toEqual(
      expect.arrayContaining([{ name: 'invoices', queueUrl: 'https://sqs/invoices' }]),
    );
  });

  it('two forFeature calls register both queues in the same registry', async () => {
    @Injectable()
    class FakeAppModule {}

    const module = await Test.createTestingModule({
      imports: [
        SqsModule.forRoot({ region: 'us-east-1' }),
        SqsModule.forFeature([{ name: 'queueA', queueUrl: 'https://sqs/a' }]),
        SqsModule.forFeature([{ name: 'queueB', queueUrl: 'https://sqs/b' }]),
      ],
      providers: [FakeAppModule],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getQueue('queueA')).toBeDefined();
    expect(registry.getQueue('queueB')).toBeDefined();
  });
});

describe('SqsModule.forFeature with injectable queue class', () => {
  it('auto-registers config class as provider — no explicit providers declaration needed', async () => {
    @Injectable()
    @InjectableQueue()
    class PaymentsQueue implements SqsQueue {
      name = 'payments';
      queueUrl = 'https://sqs/payments';
    }

    const module = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ region: 'us-east-1' }), SqsModule.forFeature([PaymentsQueue])],
    }).compile();

    expect(module.get(PaymentsQueue)).toBeInstanceOf(PaymentsQueue);
  });

  it('resolves a config class and registers the queue', async () => {
    @Injectable()
    @InjectableQueue()
    class PaymentsQueue implements SqsQueue {
      name = 'payments';
      queueUrl = 'https://sqs/payments';
    }

    const module = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ region: 'us-east-1' }), SqsModule.forFeature([PaymentsQueue])],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getQueue('payments')).toMatchObject({
      name: 'payments',
      queueUrl: 'https://sqs/payments',
    });
  });

  it('accepts a mix of static options and config classes', async () => {
    @Injectable()
    class OrdersQueue implements SqsQueue {
      name = 'orders';
      queueUrl = 'https://sqs/orders';
    }

    const module = await Test.createTestingModule({
      imports: [
        SqsModule.forRoot({ region: 'us-east-1' }),
        SqsModule.forFeature([
          { name: 'static-queue', queueUrl: 'https://sqs/static' },
          OrdersQueue,
        ]),
      ],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getQueue('static-queue')).toBeDefined();
    expect(registry.getQueue('orders')).toBeDefined();
  });

  it('config class is injectable and SQS_FEATURE_QUEUES reflects static-only entries', async () => {
    @Injectable()
    class InvoicesQueue implements SqsQueue {
      name = 'invoices';
      queueUrl = 'https://sqs/invoices';
      batchSize = 3;
    }

    const module = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ region: 'us-east-1' }), SqsModule.forFeature([InvoicesQueue])],
    }).compile();

    expect(module.get(InvoicesQueue)).toBeInstanceOf(InvoicesQueue);
    const registry = module.get(SqsRegistry);
    expect(registry.getQueue('invoices')).toMatchObject({
      name: 'invoices',
      queueUrl: 'https://sqs/invoices',
      batchSize: 3,
    });
    expect(module.get(SQS_FEATURE_QUEUES)).toEqual([]);
  });

  it('throws when config class returns empty name', async () => {
    @Injectable()
    class BadNameQueue implements SqsQueue {
      name = '';
      queueUrl = 'https://sqs/bad';
    }

    await expect(
      Test.createTestingModule({
        imports: [SqsModule.forRoot({ region: 'us-east-1' }), SqsModule.forFeature([BadNameQueue])],
      }).compile(),
    ).rejects.toThrow('name cannot be empty');
  });

  it('throws when config class returns empty queueUrl', async () => {
    @Injectable()
    class BadUrlQueue implements SqsQueue {
      name = 'no-url';
      queueUrl = '';
    }

    await expect(
      Test.createTestingModule({
        imports: [SqsModule.forRoot({ region: 'us-east-1' }), SqsModule.forFeature([BadUrlQueue])],
      }).compile(),
    ).rejects.toThrow('queueUrl cannot be empty');
  });

  it('two config classes register two separate queues', async () => {
    @Injectable()
    class QueueA implements SqsQueue {
      name = 'queue-a';
      queueUrl = 'https://sqs/a';
    }

    @Injectable()
    class QueueB implements SqsQueue {
      name = 'queue-b';
      queueUrl = 'https://sqs/b';
    }

    const module = await Test.createTestingModule({
      imports: [SqsModule.forRoot({ region: 'us-east-1' }), SqsModule.forFeature([QueueA, QueueB])],
    }).compile();

    const registry = module.get(SqsRegistry);
    expect(registry.getQueue('queue-a')).toBeDefined();
    expect(registry.getQueue('queue-b')).toBeDefined();
  });
});
