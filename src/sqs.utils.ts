import type { PipeTransform, Type } from '@nestjs/common';

export function isPipeTransform(value: unknown): value is PipeTransform {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as PipeTransform).transform === 'function'
  );
}

/** Returns true for non-pipe constructors (DTO classes). Pipe classes have `prototype.transform`. */
export function isClass(value: unknown): value is Type<unknown> {
  if (typeof value !== 'function') return false;
  const proto = (value as { prototype?: Record<string, unknown> }).prototype;
  return !proto || typeof proto['transform'] !== 'function';
}
