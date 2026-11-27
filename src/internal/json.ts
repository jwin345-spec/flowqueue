/**
 * `JSON.stringify` with its real return type: it yields `undefined` for
 * `undefined`, functions and symbols, which the standard lib typing omits.
 */
export function stringifyJson(value: unknown): string | undefined {
  const text: string | undefined = JSON.stringify(value);
  return text;
}

/**
 * Normalises a value the way a JSON column would store it, so the in-memory
 * adapter exposes the same serialisation semantics as durable backends.
 */
export function toJsonValue(value: unknown): unknown {
  const text = stringifyJson(value);
  return text === undefined ? null : (JSON.parse(text) as unknown);
}

/** Serialises a value for a JSON/JSONB query parameter. */
export function toJsonText(value: unknown): string {
  return stringifyJson(value) ?? 'null';
}
