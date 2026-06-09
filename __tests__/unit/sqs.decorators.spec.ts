import 'reflect-metadata';

import {
  SQS_BATCH_ACKS_METADATA,
  SQS_BATCH_CONTEXTS_METADATA,
  SQS_BATCH_HANDLER_METADATA,
  SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA,
  SQS_BATCH_PAYLOADS_METADATA,
  SQS_CONTEXT_METADATA,
  SQS_HANDLER_METADATA,
  SQS_MESSAGE_ATTRIBUTES_METADATA,
  SQS_PAYLOAD_METADATA,
} from '../../src/sqs.constants';
import {
  SqsAcks,
  SqsBatchContexts,
  SqsBatchMessageAttributes,
  SqsContext,
  SqsHandler,
  SqsHandlerBatch,
  SqsMessageAttributes,
  SqsPayload,
  SqsPayloads,
} from '../../src/sqs.decorators';

describe('SqsHandler', () => {
  it('stores queueName and empty pipes when no pipes are given', () => {
    class MyClass {
      @SqsHandler('my-queue')
      handle() {}
    }

    const meta = Reflect.getMetadata(SQS_HANDLER_METADATA, MyClass.prototype.handle);
    expect(meta).toEqual({ queueName: 'my-queue', pipes: [] });
  });

  it('stores pipes in metadata', () => {
    const mockPipe = { transform: jest.fn() };

    class MyClass {
      @SqsHandler('my-queue', mockPipe)
      handle() {}
    }

    const meta = Reflect.getMetadata(SQS_HANDLER_METADATA, MyClass.prototype.handle);
    expect(meta.pipes).toContain(mockPipe);
  });

  it('does not set metadata on methods without the decorator', () => {
    class MyClass {
      handle() {}
    }

    const meta = Reflect.getMetadata(SQS_HANDLER_METADATA, MyClass.prototype.handle);
    expect(meta).toBeUndefined();
  });
});

describe('SqsPayload', () => {
  it('stores param metadata with type payload and correct index', () => {
    class MyClass {
      handle(@SqsPayload() _payload: unknown) {}
    }

    const meta = Reflect.getMetadata(SQS_PAYLOAD_METADATA, MyClass.prototype, 'handle');
    expect(meta).toHaveLength(1);
    expect(meta[0]).toEqual({ index: 0, type: 'payload', pipes: [] });
  });

  it('stores pipes in param metadata', () => {
    const mockPipe = { transform: jest.fn() };

    class MyClass {
      handle(@SqsPayload(mockPipe) _payload: unknown) {}
    }

    const meta = Reflect.getMetadata(SQS_PAYLOAD_METADATA, MyClass.prototype, 'handle');
    expect(meta[0].pipes).toContain(mockPipe);
  });
});

describe('SqsMessageAttributes', () => {
  it('stores param metadata with type messageAttributes', () => {
    class MyClass {
      handle(@SqsMessageAttributes() _attrs: unknown) {}
    }

    const meta = Reflect.getMetadata(SQS_MESSAGE_ATTRIBUTES_METADATA, MyClass.prototype, 'handle');
    expect(meta).toHaveLength(1);
    expect(meta[0].type).toBe('messageAttributes');
  });
});

describe('SqsContext', () => {
  it('stores param metadata with type context', () => {
    class MyClass {
      handle(@SqsContext() _ctx: unknown) {}
    }

    const meta = Reflect.getMetadata(SQS_CONTEXT_METADATA, MyClass.prototype, 'handle');
    expect(meta).toHaveLength(1);
    expect(meta[0].type).toBe('context');
  });
});

describe('SqsHandlerBatch', () => {
  it('stores queueName and empty pipes under SQS_BATCH_HANDLER_METADATA', () => {
    class MyClass {
      @SqsHandlerBatch('orders')
      handle() {}
    }
    const meta = Reflect.getMetadata(SQS_BATCH_HANDLER_METADATA, MyClass.prototype.handle);
    expect(meta).toEqual({ queueName: 'orders', pipes: [] });
  });

  it('stores pipes in batch handler metadata', () => {
    const mockPipe = { transform: jest.fn() };
    class MyClass {
      @SqsHandlerBatch('orders', mockPipe)
      handle() {}
    }
    const meta = Reflect.getMetadata(SQS_BATCH_HANDLER_METADATA, MyClass.prototype.handle);
    expect(meta.pipes).toContain(mockPipe);
  });

  it('does not set SQS_HANDLER_METADATA on methods decorated with @SqsHandlerBatch', () => {
    class MyClass {
      @SqsHandlerBatch('orders')
      handle() {}
    }
    expect(Reflect.getMetadata(SQS_HANDLER_METADATA, MyClass.prototype.handle)).toBeUndefined();
  });
});

describe('batch param decorators', () => {
  it('@SqsPayloads stores type "payloads" under SQS_BATCH_PAYLOADS_METADATA', () => {
    class MyClass {
      handle(@SqsPayloads() _p: unknown[]) {}
    }
    const meta = Reflect.getMetadata(SQS_BATCH_PAYLOADS_METADATA, MyClass.prototype, 'handle');
    expect(meta).toHaveLength(1);
    expect(meta[0]).toEqual({ index: 0, type: 'payloads', pipes: [] });
  });

  it('@SqsBatchMessageAttributes stores type "messageAttributes" under SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA', () => {
    class MyClass {
      handle(@SqsBatchMessageAttributes() _h: unknown[]) {}
    }
    const meta = Reflect.getMetadata(
      SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA,
      MyClass.prototype,
      'handle',
    );
    expect(meta[0].type).toBe('messageAttributes');
  });

  it('@SqsBatchContexts stores type "contexts" under SQS_BATCH_CONTEXTS_METADATA', () => {
    class MyClass {
      handle(@SqsBatchContexts() _c: unknown[]) {}
    }
    const meta = Reflect.getMetadata(SQS_BATCH_CONTEXTS_METADATA, MyClass.prototype, 'handle');
    expect(meta[0].type).toBe('contexts');
  });

  it('@SqsAcks stores type "acks" under SQS_BATCH_ACKS_METADATA', () => {
    class MyClass {
      handle(@SqsAcks() _a: unknown[]) {}
    }
    const meta = Reflect.getMetadata(SQS_BATCH_ACKS_METADATA, MyClass.prototype, 'handle');
    expect(meta[0].type).toBe('acks');
  });

  it('batch metadata does not bleed across methods', () => {
    class MyClass {
      handleA(@SqsPayloads() _p: unknown[]) {}
      handleB(@SqsAcks() _a: unknown[]) {}
    }
    expect(
      Reflect.getMetadata(SQS_BATCH_PAYLOADS_METADATA, MyClass.prototype, 'handleB'),
    ).toBeUndefined();
    expect(
      Reflect.getMetadata(SQS_BATCH_ACKS_METADATA, MyClass.prototype, 'handleA'),
    ).toBeUndefined();
  });

  it('batch param metadata uses different keys than single-message metadata', () => {
    class MyClass {
      handle(@SqsPayload() _p: unknown, @SqsPayloads() _ps: unknown[]) {}
    }
    const singleMeta = Reflect.getMetadata(SQS_PAYLOAD_METADATA, MyClass.prototype, 'handle');
    const batchMeta = Reflect.getMetadata(SQS_BATCH_PAYLOADS_METADATA, MyClass.prototype, 'handle');
    expect(singleMeta).toHaveLength(1);
    expect(batchMeta).toHaveLength(1);
    expect(singleMeta[0].type).toBe('payload');
    expect(batchMeta[0].type).toBe('payloads');
  });

  describe('@SqsPayloads — type-as-first-arg (auto-validation)', () => {
    class ItemDto {
      id!: string;
    }

    it('stores inferredType when a DTO class is the first arg', () => {
      class MyClass {
        handle(@SqsPayloads(ItemDto) _p: ItemDto[]) {}
      }
      const meta = Reflect.getMetadata(SQS_BATCH_PAYLOADS_METADATA, MyClass.prototype, 'handle');
      expect(meta[0].inferredType).toBe(ItemDto);
      expect(meta[0].pipes).toEqual([]);
    });

    it('does not store inferredType when called with no args', () => {
      class MyClass {
        handle(@SqsPayloads() _p: unknown[]) {}
      }
      const meta = Reflect.getMetadata(SQS_BATCH_PAYLOADS_METADATA, MyClass.prototype, 'handle');
      expect(meta[0].inferredType).toBeUndefined();
      expect(meta[0].pipes).toEqual([]);
    });

    it('treats a pipe instance as first arg — no inferredType set', () => {
      const mockPipe = { transform: jest.fn() };
      class MyClass {
        handle(@SqsPayloads(mockPipe) _p: unknown[]) {}
      }
      const meta = Reflect.getMetadata(SQS_BATCH_PAYLOADS_METADATA, MyClass.prototype, 'handle');
      expect(meta[0].inferredType).toBeUndefined();
      expect(meta[0].pipes).toContain(mockPipe);
    });

    it('stores inferredType and extra pipes when DTO class + pipe are both given', () => {
      const mockPipe = { transform: jest.fn() };
      class MyClass {
        handle(@SqsPayloads(ItemDto, mockPipe) _p: ItemDto[]) {}
      }
      const meta = Reflect.getMetadata(SQS_BATCH_PAYLOADS_METADATA, MyClass.prototype, 'handle');
      expect(meta[0].inferredType).toBe(ItemDto);
      expect(meta[0].pipes).toContain(mockPipe);
    });
  });

  describe('@SqsBatchMessageAttributes — type-as-first-arg (auto-validation)', () => {
    class HeaderDto {
      traceId!: string;
    }

    it('stores inferredType when a DTO class is the first arg', () => {
      class MyClass {
        handle(@SqsBatchMessageAttributes(HeaderDto) _h: HeaderDto[]) {}
      }
      const meta = Reflect.getMetadata(
        SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA,
        MyClass.prototype,
        'handle',
      );
      expect(meta[0].inferredType).toBe(HeaderDto);
      expect(meta[0].pipes).toEqual([]);
    });
  });
});

describe('multiple param decorators on the same method', () => {
  it('accumulates metadata without overwriting', () => {
    class MyClass {
      handle(@SqsPayload() _payload: unknown, @SqsMessageAttributes() _attrs: unknown) {}
    }

    const payloadMeta = Reflect.getMetadata(SQS_PAYLOAD_METADATA, MyClass.prototype, 'handle');
    const attrsMeta = Reflect.getMetadata(
      SQS_MESSAGE_ATTRIBUTES_METADATA,
      MyClass.prototype,
      'handle',
    );
    expect(payloadMeta).toHaveLength(1);
    expect(attrsMeta).toHaveLength(1);
    expect(payloadMeta[0].index).toBe(0);
    expect(attrsMeta[0].index).toBe(1);
  });

  it('does not bleed metadata across different methods', () => {
    class MyClass {
      handleA(@SqsPayload() _payload: unknown) {}
      handleB(@SqsMessageAttributes() _attrs: unknown) {}
    }

    const payloadOnB = Reflect.getMetadata(SQS_PAYLOAD_METADATA, MyClass.prototype, 'handleB');
    const attrsOnA = Reflect.getMetadata(
      SQS_MESSAGE_ATTRIBUTES_METADATA,
      MyClass.prototype,
      'handleA',
    );
    expect(payloadOnB).toBeUndefined();
    expect(attrsOnA).toBeUndefined();
  });
});
