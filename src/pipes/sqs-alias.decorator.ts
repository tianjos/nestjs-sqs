import type { Type } from '@nestjs/common';

const ALIAS_METADATA_KEY = 'sqs:alias:names';

/**
 * Mapeia um ou mais nomes externos para a propriedade do DTO.
 * Tenta cada alias na ordem declarada, depois usa o nome original da propriedade como fallback.
 *
 * Requer SqsValidationPipe para aplicar o mapeamento — o decorator armazena
 * metadados que o pipe consome antes de chamar plainToInstance.
 *
 * @example
 * // aceita "order_id" do payload externo, mapeia para orderId
 * @Alias("order_id")
 * orderId: string;
 *
 * @example
 * // múltiplos aliases — tenta na ordem
 * @Alias("total_amount_cents", "amount_cents")
 * amountCents: number;
 */
export function Alias(...names: string[]): PropertyDecorator {
  return (target, propertyKey) => {
    const existing: Record<string, string[]> =
      Reflect.getMetadata(ALIAS_METADATA_KEY, target) ?? {};
    existing[propertyKey as string] = names;
    Reflect.defineMetadata(ALIAS_METADATA_KEY, existing, target);
  };
}

/**
 * Pré-processa um objeto plain aplicando os aliases definidos via @Alias.
 * Para cada propriedade com alias, tenta os nomes externos na ordem declarada
 * e usa o nome original como fallback.
 */
export function applyAliases<T extends object>(schema: Type<T>, raw: unknown): unknown {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return raw;

  const source = raw as Record<string, unknown>;
  const aliasMap: Record<string, string[]> =
    Reflect.getMetadata(ALIAS_METADATA_KEY, schema.prototype) ?? {};

  if (Object.keys(aliasMap).length === 0) return raw;

  const result: Record<string, unknown> = { ...source };

  for (const [prop, aliases] of Object.entries(aliasMap)) {
    // eslint-disable-next-line security/detect-object-injection -- prop comes from Reflect.getMetadata, not user input
    if (result[prop] !== undefined) continue;
    for (const alias of aliases) {
      // eslint-disable-next-line security/detect-object-injection -- alias names are caller-controlled decorator args, not user input
      if (source[alias] !== undefined) {
        // eslint-disable-next-line security/detect-object-injection -- prop comes from Reflect.getMetadata, not user input
        result[prop] = source[alias];
        break;
      }
    }
  }

  return result;
}
