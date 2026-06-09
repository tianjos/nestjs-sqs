import type { Message } from '@aws-sdk/client-sqs';
import type { ArgumentsHost, ModuleMetadata, PipeTransform, Type } from '@nestjs/common';

export interface SqsErrorContext {
  queueName: string;
  messageId: string;
  receiveCount: number;
  message: Message;
  handlerType: 'single' | 'batch';
}

export interface SqsLogContext {
  message: string;
  queue: string;
  messageId: string;
  receiveCount: number;
  handlerType: 'single' | 'batch';
  error: {
    name: string;
    message: string;
    stack?: string;
  };
}

export interface SqsObservabilityService {
  captureException(err: unknown, context: SqsErrorContext): void;
}

export interface SqsClsOptions {
  enabled: boolean;
  /** @default "messageId" — stable across retries; use "uuid" to match the HTTP request model */
  correlationId?: 'messageId' | 'uuid';
}

export interface SqsCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
}

export interface SqsRootOptions {
  region: string;
  credentials?: SqsCredentials;
  endpoint?: string;
  defaultBatchSize?: number;
  defaultVisibilityTimeout?: number;
  defaultWaitTimeSeconds?: number;
  observability?: Type<SqsObservabilityService>;
  cls?: SqsClsOptions;
}

export interface SqsRootAsyncOptions extends Pick<ModuleMetadata, 'imports'> {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- mirrors NestJS factory pattern; typed args come from inject[]
  useFactory: (...args: any[]) => Promise<SqsRootOptions> | SqsRootOptions;
  inject?: unknown[];
}

export interface SqsQueueOptions {
  name: string;
  queueUrl: string;
  batchSize?: number;
  visibilityTimeout?: number;
  waitTimeSeconds?: number;
  /** undefined = total parallel | 1 = serialized | N = N simultaneous messages in the batch */
  concurrency?: number;
  /** Threshold for DLQ warning. When ApproximateReceiveCount >= maxReceiveCount - 1, a warn log is emitted. Should match the queue's redrive policy maxReceiveCount. */
  maxReceiveCount?: number;
}

export interface SqsQueue {
  name: string;
  queueUrl: string;
  batchSize?: number;
  visibilityTimeout?: number;
  waitTimeSeconds?: number;
  concurrency?: number;
  maxReceiveCount?: number;
}

export type SqsFeatureInput = SqsQueueOptions | Type<SqsQueue>;

export interface SqsHandlerMetadata {
  queueName: string;
  pipes: Array<Type<PipeTransform> | PipeTransform>;
}

export interface SqsParamMetadata {
  index: number;
  type: 'payload' | 'messageAttributes' | 'context' | 'ack';
  pipes: Array<Type<PipeTransform> | PipeTransform>;
  inferredType?: Type<unknown>;
}

export interface SqsConsumerStatus {
  queueName: string;
  isRunning: boolean;
  isIdle: boolean;
}

export interface SqsMessageOptions {
  delaySeconds?: number;
  messageGroupId?: string;
  messageDeduplicationId?: string;
  messageAttributes?: Record<string, { DataType: string; StringValue: string }>;
}

export interface ExceptionFilterMetadata {
  func: (error: unknown, host: ArgumentsHost) => Promise<void> | void;
  exceptionMetatypes: Type<unknown>[];
}

export type SqsHandlerType = 'single' | 'batch';

export interface RegisterHandlerOptions {
  queueName: string;
  target: object;
  methodName: string | symbol;
  pipes: Array<Type<PipeTransform> | PipeTransform>;
  paramsMeta: SqsParamMetadata[];
  filters: ExceptionFilterMetadata[];
  handlerType: 'single';
}

export interface SqsBatchHandlerMetadata {
  queueName: string;
  pipes: Array<Type<PipeTransform> | PipeTransform>;
}

export interface SqsBatchParamMetadata {
  index: number;
  type: 'payloads' | 'messageAttributes' | 'contexts' | 'acks';
  pipes: Array<Type<PipeTransform> | PipeTransform>;
  inferredType?: Type<unknown>;
}

export interface RegisterBatchHandlerOptions {
  queueName: string;
  target: object;
  methodName: string | symbol;
  pipes: Array<Type<PipeTransform> | PipeTransform>;
  paramsMeta: SqsBatchParamMetadata[];
  filters: ExceptionFilterMetadata[];
  handlerType: 'batch';
}
