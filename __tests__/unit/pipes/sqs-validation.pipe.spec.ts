import { plainToInstance } from 'class-transformer';
import { validate } from 'class-validator';

import { SqsValidationPipe } from '../../../src/pipes/sqs-validation.pipe';
import { SqsMessageValidationException } from '../../../src/sqs.exceptions';

jest.mock('class-transformer', () => ({ plainToInstance: jest.fn() }));
jest.mock('class-validator', () => ({ validate: jest.fn() }));

const mockPlainToInstance = plainToInstance as jest.Mock;
const mockValidate = validate as jest.Mock;

class CreateOrderDto {
  orderId!: number;
}

describe('SqsValidationPipe', () => {
  let pipe: SqsValidationPipe;

  beforeEach(() => {
    jest.clearAllMocks();
    pipe = new SqsValidationPipe(CreateOrderDto);
  });

  it('returns the transformed instance when validation passes', async () => {
    const instance = new CreateOrderDto();
    mockPlainToInstance.mockReturnValue(instance);
    mockValidate.mockResolvedValue([]);

    const result = await pipe.transform({ orderId: 1 });
    expect(result).toBe(instance);
  });

  it('calls plainToInstance with schema, value and default options', async () => {
    const raw = { orderId: 2 };
    mockPlainToInstance.mockReturnValue({});
    mockValidate.mockResolvedValue([]);

    await pipe.transform(raw);
    expect(mockPlainToInstance).toHaveBeenCalledWith(CreateOrderDto, raw, {
      enableImplicitConversion: true,
    });
  });

  it('merges custom options over defaults', async () => {
    const pipe = new SqsValidationPipe(CreateOrderDto, { enableImplicitConversion: false });
    mockPlainToInstance.mockReturnValue({});
    mockValidate.mockResolvedValue([]);

    await pipe.transform({ orderId: 1 });
    expect(mockPlainToInstance).toHaveBeenCalledWith(
      CreateOrderDto,
      { orderId: 1 },
      {
        enableImplicitConversion: false,
      },
    );
  });

  it('throws SqsMessageValidationException when validation fails', async () => {
    mockPlainToInstance.mockReturnValue({});
    mockValidate.mockResolvedValue([{ constraints: { isNumber: 'orderId must be a number' } }]);

    await expect(pipe.transform({})).rejects.toBeInstanceOf(SqsMessageValidationException);
  });

  it('exception.name is "SqsMessageValidationException"', async () => {
    mockPlainToInstance.mockReturnValue({});
    mockValidate.mockResolvedValue([{ constraints: { isNumber: 'orderId must be a number' } }]);

    const err = await pipe.transform({}).catch((e: unknown) => e);
    expect((err as SqsMessageValidationException).name).toBe('SqsMessageValidationException');
  });

  it('includes constraint values (not keys) in the exception message', async () => {
    mockPlainToInstance.mockReturnValue({});
    mockValidate.mockResolvedValue([
      {
        constraints: {
          isNotEmpty: 'orderId should not be empty',
          isNumber: 'orderId must be a number',
        },
      },
    ]);

    await expect(pipe.transform({})).rejects.toThrow(
      'orderId should not be empty, orderId must be a number',
    );
  });

  it('combines errors from multiple fields with " | "', async () => {
    mockPlainToInstance.mockReturnValue({});
    mockValidate.mockResolvedValue([
      { constraints: { isNotEmpty: 'field1 required' } },
      { constraints: { isString: 'field2 must be string' } },
    ]);

    await expect(pipe.transform({})).rejects.toThrow('field1 required | field2 must be string');
  });

  it('exception.details contains the full class-validator errors array', async () => {
    const validationErrors = [{ constraints: { isNumber: 'orderId must be a number' } }];
    mockPlainToInstance.mockReturnValue({});
    mockValidate.mockResolvedValue(validationErrors);

    const err = await pipe.transform({}).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(SqsMessageValidationException);
    expect((err as SqsMessageValidationException).details).toBe(validationErrors);
  });

  describe('array handling', () => {
    it('validates each item and returns an array of validated instances', async () => {
      const instance1 = new CreateOrderDto();
      const instance2 = new CreateOrderDto();
      mockPlainToInstance.mockReturnValueOnce(instance1).mockReturnValueOnce(instance2);
      mockValidate.mockResolvedValue([]);

      const result = await pipe.transform([{ orderId: 1 }, { orderId: 2 }]);
      expect(result).toEqual([instance1, instance2]);
    });

    it('throws SqsMessageValidationException when one item in the array is invalid', async () => {
      mockPlainToInstance
        .mockReturnValueOnce(new CreateOrderDto())
        .mockReturnValueOnce(new CreateOrderDto());
      mockValidate
        .mockResolvedValueOnce([])
        .mockResolvedValueOnce([{ constraints: { isNumber: 'orderId must be a number' } }]);

      await expect(pipe.transform([{ orderId: 1 }, { orderId: 'bad' }])).rejects.toBeInstanceOf(
        SqsMessageValidationException,
      );
    });

    it('does not wrap a single object in an array', async () => {
      const instance = new CreateOrderDto();
      mockPlainToInstance.mockReturnValue(instance);
      mockValidate.mockResolvedValue([]);

      const result = await pipe.transform({ orderId: 1 });
      expect(Array.isArray(result)).toBe(false);
      expect(result).toBe(instance);
    });
  });
});
