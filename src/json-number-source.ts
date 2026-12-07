export function parseJsonNumberSource(
  text: string,
  convert: (value: number, source: string) => unknown,
): unknown {
  return JSON.parse(text, (_key, value: unknown, context?: { source?: string }) =>
    typeof value === 'number' && context?.source !== undefined ? convert(value, context.source) : value);
}
