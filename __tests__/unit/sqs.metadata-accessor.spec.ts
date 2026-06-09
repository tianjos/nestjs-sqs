import type { PipeTransform } from '@nestjs/common';
import {
  EXCEPTION_FILTERS_METADATA,
  FILTER_CATCH_EXCEPTIONS,
  PIPES_METADATA,
} from '@nestjs/common/constants';
import type { InstanceWrapper } from '@nestjs/core/injector/instance-wrapper';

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
import { SqsMetadataAccessor } from '../../src/sqs.metadata-accessor';

const makeAccessor = () => new SqsMetadataAccessor();

describe('SqsMetadataAccessor', () => {
  let accessor: SqsMetadataAccessor;

  beforeEach(() => {
    accessor = makeAccessor();
  });

  describe('getHandlerMetadata', () => {
    it('returns metadata stored under SQS_HANDLER_METADATA', () => {
      const fn: object = () => {};
      const meta = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_HANDLER_METADATA, meta, fn);
      expect(accessor.getHandlerMetadata(fn)).toEqual(meta);
    });

    it('returns undefined when metadata is absent', () => {
      const fn: object = () => {};
      expect(accessor.getHandlerMetadata(fn)).toBeUndefined();
    });
  });

  describe('getParamMetadata', () => {
    it('aggregates all param metadata types', () => {
      const target = {};
      Reflect.defineMetadata(
        SQS_PAYLOAD_METADATA,
        [{ index: 0, type: 'payload', pipes: [] }],
        target,
        'handle',
      );
      Reflect.defineMetadata(
        SQS_MESSAGE_ATTRIBUTES_METADATA,
        [{ index: 1, type: 'messageAttributes', pipes: [] }],
        target,
        'handle',
      );
      Reflect.defineMetadata(
        SQS_CONTEXT_METADATA,
        [{ index: 2, type: 'context', pipes: [] }],
        target,
        'handle',
      );
      const result = accessor.getParamMetadata(target, 'handle');
      expect(result).toHaveLength(3);
    });

    it('returns empty array when no param metadata is set', () => {
      expect(accessor.getParamMetadata({}, 'missing')).toEqual([]);
    });
  });

  describe('getFiltersMetadata', () => {
    it('returns empty array when no @UseFilters is set', () => {
      expect(accessor.getFiltersMetadata(() => {})).toEqual([]);
    });

    it('resolves filter class to { func, exceptionMetatypes }', () => {
      class MyError extends Error {}
      class MyFilter {
        catch = jest.fn();
      }
      Reflect.defineMetadata(FILTER_CATCH_EXCEPTIONS, [MyError], MyFilter);

      const fn: object = () => {};
      Reflect.defineMetadata(EXCEPTION_FILTERS_METADATA, [MyFilter], fn);

      const result = accessor.getFiltersMetadata(fn);
      expect(result).toHaveLength(1);
      expect(result[0].exceptionMetatypes).toEqual([MyError]);
      expect(typeof result[0].func).toBe('function');
    });

    it('resolves filter instance to { func, exceptionMetatypes }', () => {
      class MyError extends Error {}
      const catchFn = jest.fn();
      class MyFilter {
        catch = catchFn;
      }
      Reflect.defineMetadata(FILTER_CATCH_EXCEPTIONS, [MyError], MyFilter);
      const instance = new MyFilter();

      const fn: object = () => {};
      Reflect.defineMetadata(EXCEPTION_FILTERS_METADATA, [instance], fn);

      const result = accessor.getFiltersMetadata(fn);
      expect(result).toHaveLength(1);
      expect(result[0].exceptionMetatypes).toEqual([MyError]);
    });
  });

  describe('getPipesMetadata', () => {
    it('returns empty array when no @UsePipes is set', () => {
      const fn: object = () => {};
      expect(accessor.getPipesMetadata(fn)).toEqual([]);
    });

    it('returns pipes stored under PIPES_METADATA', () => {
      const pipe: PipeTransform = { transform: jest.fn() };
      const fn: object = () => {};
      Reflect.defineMetadata(PIPES_METADATA, [pipe], fn);
      expect(accessor.getPipesMetadata(fn)).toEqual([pipe]);
    });
  });

  describe('getBatchHandlerMetadata', () => {
    it('returns metadata stored under SQS_BATCH_HANDLER_METADATA', () => {
      const fn: object = () => {};
      const meta = { queueName: 'orders', pipes: [] };
      Reflect.defineMetadata(SQS_BATCH_HANDLER_METADATA, meta, fn);
      expect(accessor.getBatchHandlerMetadata(fn)).toEqual(meta);
    });

    it('returns undefined when batch handler metadata is absent', () => {
      const fn: object = () => {};
      expect(accessor.getBatchHandlerMetadata(fn)).toBeUndefined();
    });
  });

  describe('getBatchParamMetadata', () => {
    it('aggregates all batch param metadata types', () => {
      const target = {};
      Reflect.defineMetadata(
        SQS_BATCH_PAYLOADS_METADATA,
        [{ index: 0, type: 'payloads', pipes: [] }],
        target,
        'handle',
      );
      Reflect.defineMetadata(
        SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA,
        [{ index: 1, type: 'messageAttributes', pipes: [] }],
        target,
        'handle',
      );
      Reflect.defineMetadata(
        SQS_BATCH_CONTEXTS_METADATA,
        [{ index: 2, type: 'contexts', pipes: [] }],
        target,
        'handle',
      );
      Reflect.defineMetadata(
        SQS_BATCH_ACKS_METADATA,
        [{ index: 3, type: 'acks', pipes: [] }],
        target,
        'handle',
      );
      const result = accessor.getBatchParamMetadata(target, 'handle');
      expect(result).toHaveLength(4);
    });

    it('returns empty array when no batch param metadata is set', () => {
      expect(accessor.getBatchParamMetadata({}, 'missing')).toEqual([]);
    });
  });

  describe('getParamTypes', () => {
    it('returns empty array when design:paramtypes is not set', () => {
      expect(accessor.getParamTypes({}, 'handle')).toEqual([]);
    });

    it('returns the types in parameter order', () => {
      class Dto {}
      const target = {};
      Reflect.defineMetadata('design:paramtypes', [Dto, String, Object], target, 'handle');
      expect(accessor.getParamTypes(target, 'handle')).toEqual([Dto, String, Object]);
    });

    it('returns String constructor for string params emitted by TypeScript', () => {
      class Handler {
        handle(_payload: string): void {}
      }
      // emitDecoratorMetadata only emits types when at least one decorator is present on the method
      // Set manually to simulate what the compiler emits
      Reflect.defineMetadata('design:paramtypes', [String], Handler.prototype, 'handle');
      const types = accessor.getParamTypes(Handler.prototype, 'handle');
      expect(types[0]).toBe(String);
    });

    it('returns Object constructor for Record<string, string> params', () => {
      const target = {};
      Reflect.defineMetadata('design:paramtypes', [Object], target, 'handle');
      expect(accessor.getParamTypes(target, 'handle')[0]).toBe(Object);
    });

    it('returns the DTO class itself for typed DTO params', () => {
      class CreateOrderDto {}
      const target = {};
      Reflect.defineMetadata('design:paramtypes', [CreateOrderDto], target, 'handle');
      expect(accessor.getParamTypes(target, 'handle')[0]).toBe(CreateOrderDto);
    });
  });

  describe('isRequestScoped', () => {
    it('returns true when wrapper is not dependency-tree-static', () => {
      const wrapper = { isDependencyTreeStatic: () => false } as unknown as InstanceWrapper;
      expect(accessor.isRequestScoped(wrapper)).toBe(true);
    });

    it('returns false when wrapper is dependency-tree-static', () => {
      const wrapper = { isDependencyTreeStatic: () => true } as unknown as InstanceWrapper;
      expect(accessor.isRequestScoped(wrapper)).toBe(false);
    });
  });
});
