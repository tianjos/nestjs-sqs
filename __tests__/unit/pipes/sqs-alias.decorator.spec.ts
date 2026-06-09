import { plainToInstance } from 'class-transformer';
import { IsBoolean, IsDate, IsNumber, IsString } from 'class-validator';

import { Alias, applyAliases } from '../../../src/pipes/sqs-alias.decorator';
import { SqsValidationPipe } from '../../../src/pipes/sqs-validation.pipe';
import { SqsMessageValidationException } from '../../../src/sqs.exceptions';

class TestDto {
  @Alias('order_id')
  @IsString()
  orderId!: string;

  @Alias('amount_cents', 'total_cents')
  @IsNumber()
  amountCents!: number;

  @IsString()
  status!: string;
}

const toInstance = (raw: object) =>
  plainToInstance(TestDto, applyAliases(TestDto, raw), { enableImplicitConversion: true });

describe('@Alias', () => {
  it('mapeia alias para propriedade camelCase', () => {
    const result = toInstance({ order_id: 'abc' });
    expect(result.orderId).toBe('abc');
  });

  it('usa nome original como fallback quando alias não existe', () => {
    const result = toInstance({ orderId: 'abc' });
    expect(result.orderId).toBe('abc');
  });

  it('tenta primeiro alias na ordem declarada', () => {
    const result = toInstance({ amount_cents: 100 });
    expect(result.amountCents).toBe(100);
  });

  it('tenta segundo alias quando primeiro não existe', () => {
    const result = toInstance({ total_cents: 200 });
    expect(result.amountCents).toBe(200);
  });

  it('primeiro alias tem precedência quando ambos presentes', () => {
    const result = toInstance({ amount_cents: 100, total_cents: 200 });
    expect(result.amountCents).toBe(100);
  });

  it('campo sem alias funciona normalmente', () => {
    const result = toInstance({ status: 'active' });
    expect(result.status).toBe('active');
  });

  it('retorna undefined quando nem alias nem nome original existem', () => {
    const result = toInstance({});
    expect(result.orderId).toBeUndefined();
  });
});

describe('applyAliases', () => {
  it('retorna o valor original quando não há aliases na schema', () => {
    class NoAliasDto {
      name!: string;
    }
    const raw = { name: 'test' };
    expect(applyAliases(NoAliasDto, raw)).toBe(raw);
  });

  it('retorna o valor original quando não é objeto', () => {
    expect(applyAliases(TestDto, null)).toBeNull();
    expect(applyAliases(TestDto, 'string')).toBe('string');
    expect(applyAliases(TestDto, [1, 2])).toEqual([1, 2]);
  });

  it('não sobrescreve propriedade já presente com alias', () => {
    const result = applyAliases(TestDto, { orderId: 'original', order_id: 'alias' }) as Record<
      string,
      unknown
    >;
    expect(result['orderId']).toBe('original');
  });
});

describe('SqsValidationPipe — enableImplicitConversion', () => {
  class ConversionDto {
    @IsNumber()
    amount!: number;

    @IsBoolean()
    active!: boolean;

    @IsDate()
    createdAt!: Date;
  }

  let pipe: SqsValidationPipe;

  beforeEach(() => {
    pipe = new SqsValidationPipe(ConversionDto);
  });

  it('converte string → number automaticamente', async () => {
    const result = (await pipe.transform({
      amount: '100',
      active: true,
      createdAt: new Date(),
    })) as ConversionDto;
    expect(result.amount).toBe(100);
    expect(typeof result.amount).toBe('number');
  });

  it('converte string → boolean automaticamente', async () => {
    const result = (await pipe.transform({
      amount: 1,
      active: 'true',
      createdAt: new Date(),
    })) as ConversionDto;
    expect(result.active).toBe(true);
  });

  it('converte string → Date automaticamente', async () => {
    const result = (await pipe.transform({
      amount: 1,
      active: true,
      createdAt: '2026-01-01',
    })) as ConversionDto;
    expect(result.createdAt).toBeInstanceOf(Date);
  });

  it('pode ser desabilitado via options — string não passa em @IsNumber', async () => {
    const strictPipe = new SqsValidationPipe(ConversionDto, { enableImplicitConversion: false });
    await expect(
      strictPipe.transform({ amount: '100', active: true, createdAt: new Date() }),
    ).rejects.toThrow(SqsMessageValidationException);
  });
});

describe('@Alias com SqsValidationPipe', () => {
  class OrderDto {
    @Alias('order_id')
    @IsString()
    orderId!: string;
  }

  let pipe: SqsValidationPipe;

  beforeEach(() => {
    pipe = new SqsValidationPipe(OrderDto);
  });

  it('mapeia alias e valida corretamente', async () => {
    const result = (await pipe.transform({ order_id: 'abc-123' })) as OrderDto;
    expect(result.orderId).toBe('abc-123');
  });

  it('alias com valor inválido → SqsMessageValidationException', async () => {
    // enableImplicitConversion: true coerces numbers to strings, so disable it here
    const strictPipe = new SqsValidationPipe(OrderDto, { enableImplicitConversion: false });
    await expect(strictPipe.transform({ order_id: 123 })).rejects.toThrow(
      SqsMessageValidationException,
    );
  });

  it('nome original também funciona como fallback', async () => {
    const result = (await pipe.transform({ orderId: 'abc-123' })) as OrderDto;
    expect(result.orderId).toBe('abc-123');
  });
});
