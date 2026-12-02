// With the Unicode flag, valid surrogate pairs are treated as one code point.
const loneSurrogate = /[\uD800-\uDFFF]/u;

export function isIdentifier(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.trim().length > 0 &&
    value.length <= 100 &&
    value !== '.' &&
    value !== '..' &&
    !value.includes('\0') &&
    !loneSurrogate.test(value)
  );
}
