// módulo
export { SqsModule } from "./sqs.module";

// decorators
export {
  SqsHandler,
  SqsHandlerBatch,
  SqsPayload,
  SqsMessageAttributes,
  SqsContext,
  SqsAck,
  SqsPayloads,
  SqsBatchMessageAttributes,
  SqsBatchContexts,
  SqsAcks,
  InjectSqsProducer,
} from "./sqs.decorators";

export { Alias } from "./pipes/sqs-alias.decorator";

// classes públicas
export { SqsExecutionContext } from "./sqs.context";
export { SqsArgumentsHost } from "./sqs.arguments-host";
export { SqsAckRef } from "./sqs.ack";
export { SqsProducer } from "./sqs.producer";
export { SqsHealthIndicator } from "./sqs.health";
export { SqsValidationPipe } from "./pipes/sqs-validation.pipe";

// exceções
export {
  SqsMessageValidationException,
  SqsQueueNotFoundException,
} from "./sqs.exceptions";

// interfaces e tipos
export type {
  SqsRootOptions,
  SqsRootAsyncOptions,
  SqsQueueOptions,
  SqsQueue,
  SqsFeatureInput,
  SqsParamMetadata,
  SqsBatchParamMetadata,
  SqsHandlerMetadata,
  SqsBatchHandlerMetadata,
  RegisterHandlerOptions,
  RegisterBatchHandlerOptions,
  SqsObservabilityService,
  SqsErrorContext,
  SqsConsumerStatus,
  SqsMessageOptions,
  SqsCredentials,
  SqsClsOptions,
  SqsLogContext,
} from "./sqs.interfaces";

export type { SqsAckEvent, SqsAckDuplicateEvent } from "./sqs.ack";
