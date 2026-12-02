import { BadRequestException } from '@nestjs/common';

export const MAX_MINOR_AMOUNT = 9_223_372_036_854_775_807n;

const supportedCurrencies: ReadonlySet<string> = new Set(Intl.supportedValuesOf('currency'));

export function isCurrency(value: unknown): value is string {
  return typeof value === 'string' && supportedCurrencies.has(value);
}

export function fractionDigits(currency: string): number {
  return new Intl.NumberFormat('en', { style: 'currency', currency })
    .resolvedOptions().maximumFractionDigits ?? 2;
}

export function toMinorUnits(amount: string, digits: number): bigint {
  const [whole, fraction = ''] = amount.split('.');
  if (fraction.length > digits) {
    throw new BadRequestException('The amount has too many decimal places for the currency');
  }
  const minor = BigInt(whole + fraction.padEnd(digits, '0'));
  if (minor <= 0n || minor > MAX_MINOR_AMOUNT) {
    throw new BadRequestException('The amount is outside the supported range');
  }
  return minor;
}

export function fromMinorUnits(amount: bigint, digits: number): string {
  const value = amount.toString();
  if (digits === 0) {
    return value;
  }
  const padded = value.padStart(digits + 1, '0');
  return `${padded.slice(0, -digits)}.${padded.slice(-digits)}`;
}
