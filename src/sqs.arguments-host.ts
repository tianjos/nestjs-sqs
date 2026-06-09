import type { ArgumentsHost } from '@nestjs/common';
import type { RpcArgumentsHost } from '@nestjs/common/interfaces/features/arguments-host.interface';

import type { SqsExecutionContext } from './sqs.context';

export class SqsArgumentsHost implements ArgumentsHost {
  constructor(private readonly ctx: SqsExecutionContext) {}

  getType<TContext extends string = string>(): TContext {
    return 'sqs' as TContext;
  }

  getArgs<T extends unknown[] = unknown[]>(): T {
    return [this.ctx.getPayload(), this.ctx] as unknown as T;
  }

  getArgByIndex<T = unknown>(index: number): T {
    // eslint-disable-next-line security/detect-object-injection -- index is a numeric parameter, not user-controlled string key
    return this.getArgs()[index] as T;
  }

  switchToRpc(): RpcArgumentsHost {
    const ctx = this.ctx;
    return {
      getData: <T = unknown>(): T => ctx.getPayload<T>(),
      getContext: <T = unknown>(): T => ctx as unknown as T,
    };
  }

  switchToHttp(): never {
    throw new Error('SqsArgumentsHost: cannot switch to HTTP context');
  }

  switchToWs(): never {
    throw new Error('SqsArgumentsHost: cannot switch to WebSocket context');
  }
}
