import { randomUUID } from 'crypto';

import type { Message } from '@aws-sdk/client-sqs';
import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  Optional,
  type PipeTransform,
  type Type,
} from '@nestjs/common';
import { ClsService } from 'nestjs-cls';
import pLimit from 'p-limit';
import { Consumer } from 'sqs-consumer';

import { SqsValidationPipe } from './pipes/sqs-validation.pipe';
import type { SqsAckDuplicateEvent, SqsAckEvent } from './sqs.ack';
import { SqsAckRef } from './sqs.ack';
import {
  SQS_CLS_SERVICE,
  SQS_CORRELATION_ID_ATTRIBUTE,
  SQS_OBSERVABILITY_SERVICE,
} from './sqs.constants';
import { SqsExecutionContext } from './sqs.context';
import { SqsExceptionHandler } from './sqs.exception-handler';
import { SqsMessageValidationException, SqsQueueNotFoundException } from './sqs.exceptions';
import type {
  RegisterBatchHandlerOptions,
  RegisterHandlerOptions,
  SqsBatchParamMetadata,
  SqsConsumerStatus,
  SqsErrorContext,
  SqsLogContext,
  SqsObservabilityService,
  SqsParamMetadata,
} from './sqs.interfaces';
import { SqsRegistry } from './sqs.registry';

const AUTO_VALIDATABLE_TYPES = new Set(['payload', 'messageAttributes'] as const);
const AUTO_VALIDATABLE_BATCH_TYPES = new Set(['payloads', 'messageAttributes'] as const);

@Injectable()
export class SqsManager implements OnModuleDestroy {
  private readonly logger = new Logger(SqsManager.name);
  private readonly consumers = new Map<string, Consumer>();
  private readonly handlers = new Map<string, RegisterHandlerOptions[]>();
  private readonly activeDispatches = new Map<string, Set<Promise<unknown>>>();

  constructor(
    private readonly registry: SqsRegistry,
    private readonly exceptionHandler: SqsExceptionHandler,
    @Optional()
    @Inject(SQS_OBSERVABILITY_SERVICE)
    private readonly observabilityService?: SqsObservabilityService,
    @Optional()
    @Inject(SQS_CLS_SERVICE)
    private readonly cls?: ClsService | null,
  ) {}

  private resolveQueue(queueName: string, caller: string) {
    const queue = this.registry.getQueue(queueName);
    if (!queue) {
      throw new SqsQueueNotFoundException(queueName, caller);
    }
    return queue;
  }

  register(opts: RegisterHandlerOptions): void {
    const queue = this.resolveQueue(opts.queueName, 'SqsManager.register');

    if (queue.concurrency !== undefined && queue.concurrency <= 0) {
      throw new Error(
        `Queue "${opts.queueName}": concurrency must be a positive integer, got ${queue.concurrency}`,
      );
    }

    if (!this.handlers.has(opts.queueName)) {
      this.handlers.set(opts.queueName, []);
    }
    this.handlers.get(opts.queueName)!.push(opts);

    if (!this.consumers.has(opts.queueName)) {
      const defaults = this.registry.getDefaults();
      const queueName = opts.queueName;
      const limit = queue.concurrency ? pLimit(queue.concurrency) : null;
      const client = this.registry.getClient();

      const consumer = Consumer.create({
        shouldDeleteMessages: false,
        queueUrl: queue.queueUrl,
        batchSize: queue.batchSize ?? defaults.defaultBatchSize,
        visibilityTimeout: queue.visibilityTimeout ?? defaults.defaultVisibilityTimeout,
        waitTimeSeconds: queue.waitTimeSeconds ?? defaults.defaultWaitTimeSeconds,
        sqs: client,
        handleMessageBatch: async (messages) => {
          this.logger.debug(
            {
              message: 'SQS batch received',
              queue: queueName,
              count: messages.length,
              messageIds: messages.map((m) => m.MessageId ?? 'unknown'),
            },
            SqsManager.name,
          );

          const processMessage = async (message: Message) => {
            const ack = this.createAckRef(message, queue.queueUrl, queueName);
            const registeredHandlers = this.handlers.get(queueName) ?? [];
            await Promise.allSettled(
              registeredHandlers.map((h) => this.dispatch(message, h, queue.queueUrl, ack)),
            );
            if (!ack.isHandled && !ack.isFailed) {
              await ack.ack();
            }
          };

          const batchWork = Promise.allSettled(
            messages.map((message) =>
              limit ? limit(() => processMessage(message)) : processMessage(message),
            ),
          );

          this.trackBatch(queueName, batchWork);
          await batchWork;
          // Return value ignored by sqs-consumer when shouldDeleteMessages: false
          return undefined;
        },
      });

      consumer.on('error', (err: Error) => {
        this.logger.error(
          {
            message: 'SQS infrastructure error',
            queue: queueName,
            error: { name: err.name, message: err.message, stack: err.stack },
          },
          SqsManager.name,
        );
      });
      consumer.on('processing_error', (err: Error, msg: Message) => {
        this.logger.error(
          {
            message: 'SQS processing error',
            queue: queueName,
            messageId: msg.MessageId ?? 'unknown',
            error: { name: err.name, message: err.message, stack: err.stack },
          },
          SqsManager.name,
        );
      });
      consumer.start();
      this.logger.debug(
        {
          message: 'SQS consumer started',
          queue: queue.name,
          queueUrl: queue.queueUrl,
          batchSize: queue.batchSize ?? defaults.defaultBatchSize ?? 10,
          visibilityTimeout: queue.visibilityTimeout ?? defaults.defaultVisibilityTimeout ?? 60,
          waitTimeSeconds: queue.waitTimeSeconds ?? defaults.defaultWaitTimeSeconds ?? 20,
          concurrency: queue.concurrency ?? 'unlimited',
          handlerType: opts.handlerType,
        },
        SqsManager.name,
      );
      this.consumers.set(opts.queueName, consumer);
      this.activeDispatches.set(opts.queueName, new Set());
    }
  }

  private trackBatch(queueName: string, batch: Promise<unknown>): void {
    if (!this.activeDispatches.has(queueName)) {
      this.activeDispatches.set(queueName, new Set());
    }
    const set = this.activeDispatches.get(queueName)!;
    set.add(batch);
    // Use .then(cleanup, cleanup) instead of .finally(cleanup) so the resulting promise
    // always resolves — .finally propagates rejections, which creates unhandled rejections
    // when the tracked batch itself rejects (e.g. dispatchBatch in registerBatch).
    void batch.then(
      () => set.delete(batch),
      () => set.delete(batch),
    );
  }

  async dispatch(
    message: Message,
    handler: RegisterHandlerOptions,
    queueUrl: string,
    ack?: SqsAckRef,
  ): Promise<void> {
    const resolvedAck = ack ?? this.createAckRef(message, queueUrl, handler.queueName);
    const ctx = new SqsExecutionContext(message, handler.queueName, queueUrl, resolvedAck);
    const host = ctx.toArgumentsHost();
    await this.runInClsContext(message, handler.queueName, async () => {
      const queue = this.registry.getQueue(handler.queueName);
      const receiveCount = Number(message.Attributes?.ApproximateReceiveCount ?? 1);
      const maxReceiveCount = queue?.maxReceiveCount;
      if (maxReceiveCount && receiveCount >= maxReceiveCount - 1) {
        this.logger.warn(
          {
            message: 'SQS message approaching DLQ threshold',
            queue: handler.queueName,
            messageId: message.MessageId,
            receiveCount,
            maxReceiveCount,
          },
          SqsManager.name,
        );
      }
      try {
        const args = await this.resolveArgs(ctx, handler.paramsMeta, handler.pipes);
        await (handler.target as Record<string | symbol, (...a: unknown[]) => Promise<unknown>>)[
          handler.methodName
        ](...args);
      } catch (handlerErr) {
        let filterHandled = false;
        let filterRethrew = false;
        try {
          filterHandled = await this.exceptionHandler.tryHandle(handlerErr, host, handler.filters);
        } catch {
          filterRethrew = true;
        }
        if (!filterHandled) {
          if (!filterRethrew) {
            if (handlerErr instanceof SqsMessageValidationException) {
              await this.handleValidationError(handlerErr, message, handler.queueName, resolvedAck);
              return;
            }
            const logCtx = this.buildLogContext(handlerErr, handler.queueName, message, 'single');
            if (logCtx.receiveCount === 1) {
              this.logger.warn(logCtx, SqsManager.name);
            } else {
              this.logger.error(logCtx, SqsManager.name);
            }
            try {
              this.captureException(handlerErr, {
                queueName: handler.queueName,
                messageId: message.MessageId ?? '',
                receiveCount: logCtx.receiveCount,
                message,
                handlerType: 'single',
              });
            } catch {
              // captureException failure is non-fatal — swallowed to ensure markFailed() runs
            }
          }
          resolvedAck.markFailed();
        }
      }
    });
  }

  async resolveArgs(
    ctx: SqsExecutionContext,
    paramsMeta: SqsParamMetadata[],
    handlerPipes: Array<Type<PipeTransform> | PipeTransform>,
  ): Promise<unknown[]> {
    const args: unknown[] = [];
    for (const meta of paramsMeta) {
      let value: unknown;
      switch (meta.type) {
        case 'payload':
          value = ctx.getPayload();
          break;
        case 'messageAttributes':
          value = ctx.getMessageAttributes();
          break;
        case 'context':
          value = ctx;
          break;
        case 'ack':
          value = ctx.getAck();
          break;
      }

      if (meta.type !== 'ack' && meta.type !== 'context') {
        const pipes = [...handlerPipes, ...meta.pipes];

        if (
          pipes.length === 0 &&
          AUTO_VALIDATABLE_TYPES.has(meta.type) &&
          this.isValidatableClass(meta.inferredType)
        ) {
          pipes.push(new SqsValidationPipe(meta.inferredType));
        }

        for (const pipe of pipes) {
          value = await Promise.resolve(
            this.resolvePipe(pipe).transform(value, { type: 'custom', data: meta.type }),
          );
        }
      }

      args[meta.index] = value;
    }
    return args;
  }

  private isValidatableClass(type: unknown): type is Type<object> {
    return (
      typeof type === 'function' &&
      type !== String &&
      type !== Number &&
      type !== Boolean &&
      type !== Object &&
      type !== Array
    );
  }

  private resolvePipe(pipe: Type<PipeTransform> | PipeTransform): PipeTransform {
    if (typeof pipe === 'function') {
      return new (pipe as Type<PipeTransform>)();
    }
    return pipe;
  }

  private buildLogContext(
    err: unknown,
    queueName: string,
    message: Message,
    handlerType: 'single' | 'batch',
  ): SqsLogContext {
    return {
      message: 'Unhandled SQS exception',
      queue: queueName,
      messageId: message.MessageId ?? 'unknown',
      receiveCount: Number(message.Attributes?.ApproximateReceiveCount ?? 1),
      handlerType,
      error: {
        name: err instanceof Error ? err.name : 'UnknownError',
        message: err instanceof Error ? err.message : String(err),
        stack: err instanceof Error ? err.stack : undefined,
      },
    };
  }

  private captureException(err: unknown, context: SqsErrorContext): void {
    this.observabilityService?.captureException(err, context);
  }

  private async handleValidationError(
    err: SqsMessageValidationException,
    message: Message,
    queueName: string,
    ackRef: SqsAckRef,
  ): Promise<void> {
    this.logger.warn(
      {
        message: 'SQS message failed validation — requeueing for DLQ',
        queue: queueName,
        messageId: message.MessageId ?? 'unknown',
        receiveCount: Number(message.Attributes?.ApproximateReceiveCount ?? 1),
        error: {
          name: err.name,
          message: err.message,
          details: err.details,
        },
      },
      SqsManager.name,
    );
    // nack() → ChangeMessageVisibility(0) → message returns immediately
    // ApproximateReceiveCount increments on each cycle
    // after maxReceiveCount → SQS moves to DLQ via redrive policy
    await ackRef.nack();
  }

  private async runInClsContext(
    message: Message,
    queueName: string,
    fn: () => Promise<void>,
    extra?: { sqsBatchMessageIds: string[] },
  ): Promise<void> {
    const clsOpts = this.registry.getDefaults().cls;
    if (!this.cls || !clsOpts?.enabled) {
      await fn();
      return;
    }
    await this.cls.run(async () => {
      // 1st priority: requestId propagated by the producer via MessageAttributes
      // eslint-disable-next-line security/detect-object-injection -- constant, not user-controlled input
      const propagatedId = message.MessageAttributes?.[SQS_CORRELATION_ID_ATTRIBUTE]?.StringValue;

      // fallback: messageId or uuid per configuration
      const generatedId =
        clsOpts.correlationId === 'uuid' ? randomUUID() : (message.MessageId ?? randomUUID());

      const correlationId = propagatedId ?? generatedId;
      const correlationSource = propagatedId ? 'propagated' : 'generated';

      this.cls!.set('requestId', correlationId);
      this.cls!.set('sqsQueue', queueName);
      this.cls!.set('sqsMessageId', message.MessageId ?? 'unknown');
      this.cls!.set('receiveCount', Number(message.Attributes?.ApproximateReceiveCount ?? 1));
      this.cls!.set('correlationSource', correlationSource);
      if (extra) {
        this.cls!.set('sqsBatchMessageIds', extra.sqsBatchMessageIds);
      }

      this.logger.debug(
        {
          message: 'SQS message context initialized',
          queue: queueName,
          messageId: message.MessageId,
          correlationId,
          correlationSource,
        },
        SqsManager.name,
      );

      await fn();
    });
  }

  registerBatch(opts: RegisterBatchHandlerOptions): void {
    const queue = this.resolveQueue(opts.queueName, 'SqsManager.registerBatch');

    if (this.consumers.has(opts.queueName)) return;

    const defaults = this.registry.getDefaults();
    const queueName = opts.queueName;
    const client = this.registry.getClient();

    const consumer = Consumer.create({
      shouldDeleteMessages: false,
      queueUrl: queue.queueUrl,
      batchSize: queue.batchSize ?? defaults.defaultBatchSize,
      visibilityTimeout: queue.visibilityTimeout ?? defaults.defaultVisibilityTimeout,
      waitTimeSeconds: queue.waitTimeSeconds ?? defaults.defaultWaitTimeSeconds,
      sqs: client,
      handleMessageBatch: async (messages) => {
        this.logger.debug(
          {
            message: 'SQS batch received',
            queue: queueName,
            count: messages.length,
            messageIds: messages.map((m) => m.MessageId ?? 'unknown'),
          },
          SqsManager.name,
        );

        const batchWork = this.dispatchBatch(messages, opts, queue.queueUrl);
        this.trackBatch(queueName, batchWork);
        await batchWork;
        // Return value ignored by sqs-consumer when shouldDeleteMessages: false
        return undefined;
      },
    });

    consumer.on('error', (err: Error) => {
      this.logger.error(
        {
          message: 'SQS infrastructure error',
          queue: queueName,
          error: { name: err.name, message: err.message, stack: err.stack },
        },
        SqsManager.name,
      );
    });
    consumer.on('processing_error', (err: Error, msg: Message) => {
      this.logger.error(
        {
          message: 'SQS processing error',
          queue: queueName,
          messageId: msg.MessageId ?? 'unknown',
          error: { name: err.name, message: err.message, stack: err.stack },
        },
        SqsManager.name,
      );
    });
    consumer.start();
    this.logger.debug(
      {
        message: 'SQS consumer started',
        queue: queue.name,
        queueUrl: queue.queueUrl,
        batchSize: queue.batchSize ?? defaults.defaultBatchSize ?? 10,
        visibilityTimeout: queue.visibilityTimeout ?? defaults.defaultVisibilityTimeout ?? 60,
        waitTimeSeconds: queue.waitTimeSeconds ?? defaults.defaultWaitTimeSeconds ?? 20,
        concurrency: queue.concurrency ?? 'unlimited',
        handlerType: opts.handlerType,
      },
      SqsManager.name,
    );
    this.consumers.set(opts.queueName, consumer);
    this.activeDispatches.set(opts.queueName, new Set());
  }

  async dispatchBatch(
    messages: Message[],
    opts: RegisterBatchHandlerOptions,
    queueUrl: string,
  ): Promise<void> {
    const acks = messages.map((msg) => this.createAckRef(msg, queueUrl, opts.queueName));
    const contexts = messages.map(
      // eslint-disable-next-line security/detect-object-injection -- numeric index from Array.map callback, not user-controlled
      (msg, i) => new SqsExecutionContext(msg, opts.queueName, queueUrl, acks[i]),
    );
    const args = await this.resolveBatchArgs(contexts, acks, opts.paramsMeta, opts.pipes);
    const host =
      contexts[0]?.toArgumentsHost() ??
      new SqsExecutionContext({} as Message, opts.queueName, queueUrl).toArgumentsHost();
    let handlerSucceeded = false;
    const sqsBatchMessageIds = messages.map((m) => m.MessageId ?? '');
    const firstMessage = messages[0] ?? ({} as Message);

    await this.runInClsContext(
      firstMessage,
      opts.queueName,
      async () => {
        try {
          await (opts.target as Record<string | symbol, (...a: unknown[]) => Promise<unknown>>)[
            opts.methodName
          ](...args);
          handlerSucceeded = true;
        } catch (handlerErr) {
          let filterHandled = false;
          let filterRethrew = false;
          try {
            filterHandled = await this.exceptionHandler.tryHandle(handlerErr, host, opts.filters);
          } catch {
            filterRethrew = true;
          }
          if (!filterHandled) {
            if (!filterRethrew) {
              if (handlerErr instanceof SqsMessageValidationException) {
                await Promise.allSettled(
                  messages.map((msg, i) => {
                    // eslint-disable-next-line security/detect-object-injection -- numeric index from Array.map callback, not user-controlled
                    return this.handleValidationError(handlerErr, msg, opts.queueName, acks[i]!);
                  }),
                );
                return;
              }
              for (const msg of messages) {
                const logCtx = this.buildLogContext(handlerErr, opts.queueName, msg, 'batch');
                if (logCtx.receiveCount === 1) {
                  this.logger.warn(logCtx, SqsManager.name);
                } else {
                  this.logger.error(logCtx, SqsManager.name);
                }
              }
              try {
                this.captureException(handlerErr, {
                  queueName: opts.queueName,
                  messageId: messages.map((m) => m.MessageId).join(','),
                  receiveCount: Number(messages[0]?.Attributes?.ApproximateReceiveCount ?? 1),
                  message: messages[0] ?? ({} as Message),
                  handlerType: 'batch',
                });
              } catch {
                // captureException failure is non-fatal
              }
            }
          } else {
            handlerSucceeded = true;
          }
        }
      },
      { sqsBatchMessageIds },
    );

    if (handlerSucceeded) {
      for (const ack of acks) {
        if (!ack.isHandled && !ack.isFailed) {
          await ack.ack();
        }
      }
    }
  }

  async resolveBatchArgs(
    contexts: SqsExecutionContext[],
    acks: SqsAckRef[],
    paramsMeta: SqsBatchParamMetadata[],
    handlerPipes: Array<Type<PipeTransform> | PipeTransform>,
  ): Promise<unknown[]> {
    const args: unknown[] = [];
    for (const param of paramsMeta) {
      if (param.type === 'acks' || param.type === 'contexts') {
        args[param.index] = param.type === 'acks' ? acks : contexts;
        continue;
      }
      let value: unknown;
      switch (param.type) {
        case 'payloads':
          value = contexts.map((c) => c.getPayload());
          break;
        case 'messageAttributes':
          value = contexts.map((c) => c.getMessageAttributes());
          break;
      }

      const pipes = [...handlerPipes, ...param.pipes];
      if (
        pipes.length === 0 &&
        AUTO_VALIDATABLE_BATCH_TYPES.has(param.type as 'payloads' | 'messageAttributes') &&
        this.isValidatableClass(param.inferredType)
      ) {
        pipes.push(new SqsValidationPipe(param.inferredType));
      }

      for (const pipe of pipes) {
        value = await Promise.resolve(
          this.resolvePipe(pipe).transform(value, { type: 'custom', data: param.type }),
        );
      }
      args[param.index] = value;
    }
    return args;
  }

  private createAckRef(message: Message, queueUrl: string, queueName: string): SqsAckRef {
    const ackRef = new SqsAckRef(
      this.registry.getClient(),
      queueUrl,
      message.ReceiptHandle ?? '',
      message.MessageId ?? 'unknown',
      queueName,
    );

    ackRef.on('ack', (ctx: SqsAckEvent) => {
      this.logger.debug(
        { message: 'SQS message acked', queue: ctx.queueName, messageId: ctx.messageId },
        SqsManager.name,
      );
    });

    ackRef.on('nack', (ctx: SqsAckEvent) => {
      this.logger.debug(
        { message: 'SQS message nacked', queue: ctx.queueName, messageId: ctx.messageId },
        SqsManager.name,
      );
    });

    ackRef.on('duplicate-ack', (ctx: SqsAckDuplicateEvent) => {
      this.logger.warn(
        {
          message: 'SQS ack called after message already handled — possible handler bug',
          queue: ctx.queueName,
          messageId: ctx.messageId,
          method: ctx.method,
          note: `${ctx.method}() was called but the message was already handled. Check the handler for duplicate ack calls.`,
        },
        SqsManager.name,
      );
    });

    return ackRef;
  }

  getStatus(): SqsConsumerStatus[] {
    return [...this.consumers.entries()].map(([queueName, consumer]) => ({
      queueName,
      isRunning: consumer.status.isRunning,
      isIdle: (this.activeDispatches.get(queueName)?.size ?? 0) === 0,
    }));
  }

  async onModuleDestroy(): Promise<void> {
    const timeoutMs = parseInt(process.env['SQS_SHUTDOWN_TIMEOUT_MS'] ?? '25000', 10);

    for (const [name, consumer] of this.consumers) {
      consumer.stop();
      this.logger.debug({ message: 'SQS consumer stopped', queue: name }, SqsManager.name);
    }

    const pending = [...this.activeDispatches.values()].flatMap((s) => [...s]);
    if (pending.length === 0) return;

    this.logger.debug(
      {
        message: 'Waiting for in-flight batches to finish',
        pendingBatches: pending.length,
        timeoutMs,
      },
      SqsManager.name,
    );

    let timedOut = false;
    await Promise.race([
      Promise.allSettled(pending),
      new Promise<void>((resolve) =>
        setTimeout(() => {
          timedOut = true;
          resolve();
        }, timeoutMs),
      ),
    ]);

    if (timedOut) {
      this.logger.warn(
        {
          message: 'Graceful shutdown timeout reached — some batches may not have finished',
          timeoutMs,
          pendingBatches: pending.length,
        },
        SqsManager.name,
      );
    } else {
      this.logger.debug(
        { message: 'Graceful shutdown complete — all in-flight batches finished' },
        SqsManager.name,
      );
    }
  }
}
