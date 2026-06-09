import type { ArgumentsHost } from '@nestjs/common';

import { SqsExceptionHandler } from '../../src/sqs.exception-handler';
import type { ExceptionFilterMetadata } from '../../src/sqs.interfaces';

const makeHost = (): ArgumentsHost => ({}) as ArgumentsHost;

class HttpError extends Error {}
class ValidationError extends Error {}

describe('SqsExceptionHandler', () => {
  let handler: SqsExceptionHandler;

  beforeEach(() => {
    handler = new SqsExceptionHandler();
  });

  it('returns false when no filters are registered', async () => {
    const error = new Error('unhandled');
    await expect(handler.tryHandle(error, makeHost(), [])).resolves.toBe(false);
  });

  it('calls matching filter and returns true', async () => {
    const catchFn = jest.fn().mockResolvedValue(undefined);
    const filters: ExceptionFilterMetadata[] = [{ func: catchFn, exceptionMetatypes: [HttpError] }];
    const error = new HttpError('http error');
    await expect(handler.tryHandle(error, makeHost(), filters)).resolves.toBe(true);
    expect(catchFn).toHaveBeenCalledWith(error, expect.anything());
  });

  it('skips non-matching filter and returns false', async () => {
    const catchFn = jest.fn();
    const filters: ExceptionFilterMetadata[] = [
      { func: catchFn, exceptionMetatypes: [ValidationError] },
    ];
    const error = new HttpError('http error');
    await expect(handler.tryHandle(error, makeHost(), filters)).resolves.toBe(false);
    expect(catchFn).not.toHaveBeenCalled();
  });

  it('catch-all filter (empty exceptionMetatypes) matches any error and returns true', async () => {
    const catchFn = jest.fn().mockResolvedValue(undefined);
    const filters: ExceptionFilterMetadata[] = [{ func: catchFn, exceptionMetatypes: [] }];
    const error = new Error('any error');
    await expect(handler.tryHandle(error, makeHost(), filters)).resolves.toBe(true);
    expect(catchFn).toHaveBeenCalledWith(error, expect.anything());
  });

  it('uses first matching filter and stops', async () => {
    const first = jest.fn().mockResolvedValue(undefined);
    const second = jest.fn().mockResolvedValue(undefined);
    const filters: ExceptionFilterMetadata[] = [
      { func: first, exceptionMetatypes: [HttpError] },
      { func: second, exceptionMetatypes: [HttpError] },
    ];
    const error = new HttpError('err');
    await handler.tryHandle(error, makeHost(), filters);
    expect(first).toHaveBeenCalledTimes(1);
    expect(second).not.toHaveBeenCalled();
  });

  it('propagates when the matched filter re-throws', async () => {
    const catchFn = jest.fn().mockRejectedValue(new HttpError('re-thrown'));
    const filters: ExceptionFilterMetadata[] = [{ func: catchFn, exceptionMetatypes: [HttpError] }];
    const error = new HttpError('original');
    await expect(handler.tryHandle(error, makeHost(), filters)).rejects.toThrow('re-thrown');
  });
});
