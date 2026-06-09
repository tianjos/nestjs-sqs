import type { ArgumentsHost } from '@nestjs/common';
import { Injectable } from '@nestjs/common';

import type { ExceptionFilterMetadata } from './sqs.interfaces';

@Injectable()
export class SqsExceptionHandler {
  async tryHandle(
    error: unknown,
    host: ArgumentsHost,
    filters: ExceptionFilterMetadata[],
  ): Promise<boolean> {
    for (const filter of filters) {
      const matches =
        filter.exceptionMetatypes.length === 0 ||
        filter.exceptionMetatypes.some((ExType) => error instanceof ExType);
      if (matches) {
        await filter.func(error, host);
        return true;
      }
    }
    return false;
  }
}
