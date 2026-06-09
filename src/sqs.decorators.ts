import type { PipeTransform, Type } from '@nestjs/common';
import { Inject, SetMetadata } from '@nestjs/common';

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
  SQS_QUEUE_CONFIG_TOKEN,
} from './sqs.constants';
import type {
  SqsBatchHandlerMetadata,
  SqsBatchParamMetadata,
  SqsHandlerMetadata,
  SqsParamMetadata,
} from './sqs.interfaces';
import { SqsProducer } from './sqs.producer';
import { isClass } from './sqs.utils';

export function SqsHandler(
  queueName: string,
  ...pipes: Array<Type<PipeTransform> | PipeTransform>
): MethodDecorator {
  return (_target, _propertyKey, descriptor) => {
    const metadata: SqsHandlerMetadata = { queueName, pipes };
    Reflect.defineMetadata(SQS_HANDLER_METADATA, metadata, descriptor.value as object);
    return descriptor;
  };
}

export function SqsHandlerBatch(
  queueName: string,
  ...pipes: Array<Type<PipeTransform> | PipeTransform>
): MethodDecorator {
  return (_target, _propertyKey, descriptor) => {
    const metadata: SqsBatchHandlerMetadata = { queueName, pipes };
    Reflect.defineMetadata(SQS_BATCH_HANDLER_METADATA, metadata, descriptor.value as object);
    return descriptor;
  };
}

function createParamDecorator(
  type: SqsParamMetadata['type'],
  metadataKey: string,
): (...pipes: Array<Type<PipeTransform> | PipeTransform>) => ParameterDecorator {
  return (...pipes) =>
    (target, propertyKey, parameterIndex) => {
      const existing: SqsParamMetadata[] =
        Reflect.getMetadata(metadataKey, target, propertyKey!) ?? [];
      existing.push({ index: parameterIndex, type, pipes });
      Reflect.defineMetadata(metadataKey, existing, target, propertyKey!);
    };
}

function createBatchParamDecorator(
  type: SqsBatchParamMetadata['type'],
  metadataKey: string,
): (...pipes: Array<Type<PipeTransform> | PipeTransform>) => ParameterDecorator {
  return (...pipes) =>
    (target, propertyKey, parameterIndex) => {
      const existing: SqsBatchParamMetadata[] =
        Reflect.getMetadata(metadataKey, target, propertyKey!) ?? [];
      existing.push({ index: parameterIndex, type, pipes });
      Reflect.defineMetadata(metadataKey, existing, target, propertyKey!);
    };
}

function createAutoValidatableBatchParamDecorator(
  type: SqsBatchParamMetadata['type'],
  metadataKey: string,
): (
  typeOrFirstPipe?: Type<unknown> | PipeTransform,
  ...rest: Array<Type<PipeTransform> | PipeTransform>
) => ParameterDecorator {
  return (typeOrFirstPipe?, ...rest) =>
    (target, propertyKey, parameterIndex) => {
      let inferredType: Type<unknown> | undefined;
      let pipes: Array<Type<PipeTransform> | PipeTransform>;

      if (typeOrFirstPipe !== undefined && isClass(typeOrFirstPipe)) {
        inferredType = typeOrFirstPipe;
        pipes = rest;
      } else if (typeOrFirstPipe !== undefined) {
        pipes = [typeOrFirstPipe as PipeTransform, ...rest];
      } else {
        pipes = [];
      }

      const existing: SqsBatchParamMetadata[] =
        Reflect.getMetadata(metadataKey, target, propertyKey!) ?? [];
      const entry: SqsBatchParamMetadata = { index: parameterIndex, type, pipes };
      if (inferredType !== undefined) entry.inferredType = inferredType;
      existing.push(entry);
      Reflect.defineMetadata(metadataKey, existing, target, propertyKey!);
    };
}

export const SqsPayload = createParamDecorator('payload', SQS_PAYLOAD_METADATA);
export const SqsMessageAttributes = createParamDecorator(
  'messageAttributes',
  SQS_MESSAGE_ATTRIBUTES_METADATA,
);
export const SqsContext = createParamDecorator('context', SQS_CONTEXT_METADATA);
export const SqsAck = createParamDecorator('ack', SQS_ACK_METADATA);

export const SqsPayloads = createAutoValidatableBatchParamDecorator(
  'payloads',
  SQS_BATCH_PAYLOADS_METADATA,
);
export const SqsBatchMessageAttributes = createAutoValidatableBatchParamDecorator(
  'messageAttributes',
  SQS_BATCH_MESSAGE_ATTRIBUTES_METADATA,
);
export const SqsBatchContexts = createBatchParamDecorator('contexts', SQS_BATCH_CONTEXTS_METADATA);
export const SqsAcks = createBatchParamDecorator('acks', SQS_BATCH_ACKS_METADATA);

export const InjectSqsProducer = (): ParameterDecorator => Inject(SqsProducer);

export const InjectableQueue = (): ClassDecorator => SetMetadata(SQS_QUEUE_CONFIG_TOKEN, true);
