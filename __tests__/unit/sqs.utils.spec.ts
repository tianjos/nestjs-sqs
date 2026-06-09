import { isClass, isPipeTransform } from '../../src/sqs.utils';

describe('isPipeTransform', () => {
  it('returns true for a pipe instance (object with transform method)', () => {
    expect(isPipeTransform({ transform: jest.fn() })).toBe(true);
  });

  it('returns false for null', () => {
    expect(isPipeTransform(null)).toBe(false);
  });

  it('returns false for a plain object without transform', () => {
    expect(isPipeTransform({ foo: 'bar' })).toBe(false);
  });

  it('returns false for a function (pipe class, not instance)', () => {
    class MyPipe {
      transform(v: unknown) {
        return v;
      }
    }
    expect(isPipeTransform(MyPipe)).toBe(false);
  });
});

describe('isClass', () => {
  it('returns true for a plain DTO class (no transform on prototype)', () => {
    class OrderDto {
      id!: string;
    }
    expect(isClass(OrderDto)).toBe(true);
  });

  it('returns false for a pipe class (prototype has transform)', () => {
    class MyPipe {
      transform(v: unknown) {
        return v;
      }
    }
    expect(isClass(MyPipe)).toBe(false);
  });

  it('returns false for a pipe instance (object, not function)', () => {
    const instance = { transform: jest.fn() };
    expect(isClass(instance)).toBe(false);
  });

  it('returns false for null', () => {
    expect(isClass(null)).toBe(false);
  });

  it('returns false for a string', () => {
    expect(isClass('hello')).toBe(false);
  });
});
