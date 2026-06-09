jest.mock('@aws-sdk/client-sqs');

import { SQSClient } from '@aws-sdk/client-sqs';

import { SqsRegistry } from '../../src/sqs.registry';

describe('SqsRegistry', () => {
  let registry: SqsRegistry;

  beforeEach(() => {
    jest.clearAllMocks();
    registry = new SqsRegistry();
  });

  describe('init', () => {
    it('creates an SQSClient with the given region', () => {
      registry.init({ region: 'us-east-1' });
      expect(SQSClient).toHaveBeenCalledWith({ region: 'us-east-1' });
    });

    it('stores the root options as defaults', () => {
      const opts = { region: 'us-east-1', defaultBatchSize: 5 };
      registry.init(opts);
      expect(registry.getDefaults()).toBe(opts);
    });

    describe('credentials', () => {
      it('omitted — SQSClient created without credentials in config', () => {
        registry.init({ region: 'us-east-1' });
        expect(SQSClient).toHaveBeenCalledWith({ region: 'us-east-1' });
        const config = (SQSClient as jest.Mock).mock.calls[0][0];
        expect(config.credentials).toBeUndefined();
      });

      it('provided — SQSClient created with accessKeyId and secretAccessKey', () => {
        registry.init({
          region: 'us-east-1',
          credentials: { accessKeyId: 'AKID', secretAccessKey: 'SECRET' },
        });
        const config = (SQSClient as jest.Mock).mock.calls[0][0];
        expect(config.credentials).toMatchObject({
          accessKeyId: 'AKID',
          secretAccessKey: 'SECRET',
        });
      });

      it('sessionToken provided — included in client config', () => {
        registry.init({
          region: 'us-east-1',
          credentials: { accessKeyId: 'AKID', secretAccessKey: 'SECRET', sessionToken: 'TOKEN' },
        });
        const config = (SQSClient as jest.Mock).mock.calls[0][0];
        expect(config.credentials.sessionToken).toBe('TOKEN');
      });

      it('sessionToken omitted — not included in client config', () => {
        registry.init({
          region: 'us-east-1',
          credentials: { accessKeyId: 'AKID', secretAccessKey: 'SECRET' },
        });
        const config = (SQSClient as jest.Mock).mock.calls[0][0];
        expect(config.credentials.sessionToken).toBeUndefined();
      });

      it('throws with descriptive message when accessKeyId is empty', () => {
        expect(() =>
          registry.init({
            region: 'us-east-1',
            credentials: { accessKeyId: '', secretAccessKey: 'SECRET' },
          }),
        ).toThrow('credentials.accessKeyId and credentials.secretAccessKey are both required');
      });

      it('throws with descriptive message when secretAccessKey is empty', () => {
        expect(() =>
          registry.init({
            region: 'us-east-1',
            credentials: { accessKeyId: 'AKID', secretAccessKey: '' },
          }),
        ).toThrow('credentials.accessKeyId and credentials.secretAccessKey are both required');
      });
    });

    describe('endpoint', () => {
      it('provided — SQSClient created with the given endpoint', () => {
        registry.init({ region: 'us-east-1', endpoint: 'http://localhost:4566' });
        const config = (SQSClient as jest.Mock).mock.calls[0][0];
        expect(config.endpoint).toBe('http://localhost:4566');
      });

      it('omitted — SQSClient created without endpoint in config', () => {
        registry.init({ region: 'us-east-1' });
        const config = (SQSClient as jest.Mock).mock.calls[0][0];
        expect(config.endpoint).toBeUndefined();
      });

      it('valid URL — does not throw', () => {
        expect(() =>
          registry.init({ region: 'us-east-1', endpoint: 'http://localhost:4566' }),
        ).not.toThrow();
      });

      it('invalid URL — throws with descriptive message', () => {
        expect(() => registry.init({ region: 'us-east-1', endpoint: 'not-a-url' })).toThrow(
          'invalid endpoint "not-a-url"',
        );
      });
    });
  });

  describe('addQueue / getQueue', () => {
    beforeEach(() => registry.init({ region: 'us-east-1' }));

    it('registers a queue by name', () => {
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders' });
      expect(registry.getQueue('orders')).toMatchObject({ name: 'orders' });
    });

    it('is idempotent — calling twice with same name does not overwrite', () => {
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders-v1' });
      registry.addQueue({ name: 'orders', queueUrl: 'https://sqs/orders-v2' });
      expect(registry.getQueue('orders')!.queueUrl).toBe('https://sqs/orders-v1');
    });

    it('returns undefined for unknown queue', () => {
      expect(registry.getQueue('unknown')).toBeUndefined();
    });
  });

  describe('getClient', () => {
    it('returns the SQSClient instance created during init', () => {
      registry.init({ region: 'us-east-1' });
      const client = registry.getClient();
      expect(client).toBeInstanceOf(SQSClient);
    });
  });
});
