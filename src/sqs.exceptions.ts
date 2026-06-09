export class SqsQueueNotFoundException extends Error {
  constructor(queueName: string, context: string) {
    super(
      `SqsQueueNotFoundException: queue "${queueName}" not found in registry. ` +
        `Called from: ${context}. ` +
        `Did you add SqsModule.forFeature() with this queue name?`,
    );
    this.name = 'SqsQueueNotFoundException';
    Error.captureStackTrace?.(this, SqsQueueNotFoundException);
  }
}

export class SqsMessageValidationException extends Error {
  constructor(
    message: string,
    public readonly details?: unknown,
  ) {
    super(message);
    this.name = 'SqsMessageValidationException';
    Error.captureStackTrace?.(this, SqsMessageValidationException);
  }
}
