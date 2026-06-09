import type { PipeTransform, Type } from '@nestjs/common';
import { Injectable } from '@nestjs/common';
import {
  EXCEPTION_FILTERS_METADATA,
  FILTER_CATCH_EXCEPTIONS,
  PIPES_METADATA,
} from '@nestjs/common/constants';
import type { InstanceWrapper } from '@nestjs/core/injector/instance-wrapper';

import {
  SQS_ACK_METADATA,
  SQS_BATCH_ACKS_METADATA,
  SQS_BATCH_CONTEXTS_METADATA,
  SQS_BATCH_HANDLER_METADATA,
  SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA,
  SQS_BATCH_PAYLOADS_METADATA,
  SQS_CONTEXT_METADATA,
  SQS_HANDLER_METADATA,
  SQS_MESSAGE_ATTRIBUTES_METADATA,
  SQS_PAYLOAD_METADATA,
} from './sqs.constants';
import type {
  ExceptionFilterMetadata,
  SqsBatchHandlerMetadata,
  SqsBatchParamMetadata,
  SqsHandlerMetadata,
  SqsParamMetadata,
} from './sqs.interfaces';

@Injectable()
export class SqsMetadataAccessor {
  getHandlerMetadata(target: object): SqsHandlerMetadata | undefined {
    return Reflect.getMetadata(SQS_HANDLER_METADATA, target) as SqsHandlerMetadata | undefined;
  }

  getParamMetadata(target: object, methodName: string): SqsParamMetadata[] {
    return [
      ...((Reflect.getMetadata(SQS_PAYLOAD_METADATA, target, methodName) as SqsParamMetadata[]) ??
        []),
      ...((Reflect.getMetadata(
        SQS_MESSAGE_ATTRIBUTES_METADATA,
        target,
        methodName,
      ) as SqsParamMetadata[]) ?? []),
      ...((Reflect.getMetadata(SQS_CONTEXT_METADATA, target, methodName) as SqsParamMetadata[]) ??
        []),
      ...((Reflect.getMetadata(SQS_ACK_METADATA, target, methodName) as SqsParamMetadata[]) ?? []),
    ];
  }

  getFiltersMetadata(target: object): ExceptionFilterMetadata[] {
    const filterDefs: Array<Type<{ catch: ExceptionFilterMetadata['func'] }> | object> =
      (Reflect.getMetadata(EXCEPTION_FILTERS_METADATA, target) as Array<
        Type<{ catch: ExceptionFilterMetadata['func'] }> | object
      >) ?? [];

    return filterDefs.map((filterDef) => {
      const isClass = typeof filterDef === 'function';
      const filterClass = isClass
        ? (filterDef as Type<object>)
        : (Object.getPrototypeOf(filterDef) as { constructor: Type<object> }).constructor;
      const instance = isClass
        ? (new filterClass() as { catch: ExceptionFilterMetadata['func'] })
        : (filterDef as { catch: ExceptionFilterMetadata['func'] });
      const exceptionMetatypes: Type<unknown>[] =
        (Reflect.getMetadata(FILTER_CATCH_EXCEPTIONS, filterClass) as Type<unknown>[]) ?? [];

      return {
        func: instance.catch.bind(instance) as ExceptionFilterMetadata['func'],
        exceptionMetatypes,
      };
    });
  }

  getPipesMetadata(target: object): Array<Type<PipeTransform> | PipeTransform> {
    return (
      (Reflect.getMetadata(PIPES_METADATA, target) as Array<Type<PipeTransform> | PipeTransform>) ??
      []
    );
  }

  getBatchHandlerMetadata(target: object): SqsBatchHandlerMetadata | undefined {
    return Reflect.getMetadata(SQS_BATCH_HANDLER_METADATA, target) as
      | SqsBatchHandlerMetadata
      | undefined;
  }

  getBatchParamMetadata(target: object, methodName: string): SqsBatchParamMetadata[] {
    return [
      ...((Reflect.getMetadata(
        SQS_BATCH_PAYLOADS_METADATA,
        target,
        methodName,
      ) as SqsBatchParamMetadata[]) ?? []),
      ...((Reflect.getMetadata(
        SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA,
        target,
        methodName,
      ) as SqsBatchParamMetadata[]) ?? []),
      ...((Reflect.getMetadata(
        SQS_BATCH_CONTEXTS_METADATA,
        target,
        methodName,
      ) as SqsBatchParamMetadata[]) ?? []),
      ...((Reflect.getMetadata(
        SQS_BATCH_ACKS_METADATA,
        target,
        methodName,
      ) as SqsBatchParamMetadata[]) ?? []),
    ];
  }

  getParamTypes(target: object, methodName: string | symbol): Type<unknown>[] {
    return (Reflect.getMetadata('design:paramtypes', target, methodName) as Type<unknown>[]) ?? [];
  }

  isRequestScoped(wrapper: InstanceWrapper): boolean {
    return !wrapper.isDependencyTreeStatic();
  }
}
