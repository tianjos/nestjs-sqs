import { Injectable, Scope } from '@nestjs/common';
import { HealthIndicatorService } from '@nestjs/terminus';

import { SqsManager } from './sqs.manager';

@Injectable({ scope: Scope.TRANSIENT })
export class SqsHealthIndicator {
  constructor(
    private readonly manager: SqsManager,
    private readonly healthIndicatorService: HealthIndicatorService,
  ) {}

  check(key: string) {
    const statuses = this.manager.getStatus();
    const stopped = statuses.filter((s) => !s.isRunning);
    const isHealthy = stopped.length === 0;

    const indicator = this.healthIndicatorService.check(key);

    const consumers = statuses.map((s) => ({
      queue: s.queueName,
      running: s.isRunning,
      idle: s.isIdle,
    }));

    if (!isHealthy) {
      return indicator.down({
        consumers,
        stoppedQueues: stopped.map((s) => s.queueName),
      });
    }

    return indicator.up({ consumers });
  }
}
