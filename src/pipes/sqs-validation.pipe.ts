import type { PipeTransform, Type } from '@nestjs/common';
import type { ClassTransformOptions } from 'class-transformer';
import { plainToInstance } from 'class-transformer';
import { validate } from 'class-validator';

import { SqsMessageValidationException } from '../sqs.exceptions';

import { applyAliases } from './sqs-alias.decorator';

/**
 * Pipe de validação para handlers SQS.
 *
 * Usa `plainToInstance` com `enableImplicitConversion: true` por padrão:
 * - string → number  se o tipo declarado for number
 * - string → boolean se o tipo declarado for boolean
 * - string → Date    se o tipo declarado for Date
 * - 0/1    → false/true se o tipo declarado for boolean
 *
 * Aplica mapeamentos de @Alias antes de chamar plainToInstance.
 *
 * Para desabilitar as conversões implícitas:
 * new SqsValidationPipe(MyDto, { enableImplicitConversion: false })
 */
export class SqsValidationPipe implements PipeTransform {
  constructor(
    private readonly schema: Type<object>,
    private readonly options: ClassTransformOptions = {},
  ) {}

  async transform(value: unknown): Promise<unknown> {
    const isArray = Array.isArray(value);
    const items = isArray ? (value as unknown[]) : [value];
    const results = await Promise.all(items.map((item) => this.validateOne(item)));
    return isArray ? results : results[0];
  }

  private async validateOne(value: unknown): Promise<unknown> {
    const preprocessed = applyAliases(this.schema, value);
    const instance = plainToInstance(this.schema, preprocessed, {
      enableImplicitConversion: true,
      ...this.options,
    });
    const errors = await validate(instance as object);
    if (errors.length > 0) {
      throw new SqsMessageValidationException(
        errors.map((e) => Object.values(e.constraints ?? {}).join(', ')).join(' | '),
        errors,
      );
    }
    return instance;
  }
}
