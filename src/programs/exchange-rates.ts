import { isCurrency } from './amounts';

export const EXCHANGE_RATES = Symbol('EXCHANGE_RATES');

export type ExchangeRate = {
  numerator: bigint;
  denominator: bigint;
};

const MAX_RATE_LENGTH = 32;

export function parseExchangeRates(value: string | undefined): ReadonlyMap<string, ExchangeRate> {
  if (value === undefined || value.trim() === '') {
    return new Map();
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new Error('EXCHANGE_RATES must be a JSON object of currency pairs and positive decimal rates');
  }

  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('EXCHANGE_RATES must be a JSON object of currency pairs and positive decimal rates');
  }

  const rates = new Map<string, ExchangeRate>();
  for (const [pair, rawRate] of Object.entries(parsed)) {
    const [source, target, extra] = pair.split(':');
    if (!isCurrency(source) || !isCurrency(target) || extra !== undefined
      || typeof rawRate !== 'string' || rawRate.length > MAX_RATE_LENGTH || !/^\d+(?:\.\d+)?$/.test(rawRate)) {
      throw new Error('EXCHANGE_RATES contains an invalid currency pair or rate');
    }

    const [whole, fraction = ''] = rawRate.split('.');
    const denominator = 10n ** BigInt(fraction.length);
    const numerator = BigInt(whole) * denominator + BigInt(fraction || '0');
    if (numerator <= 0n) {
      throw new Error('EXCHANGE_RATES rates must be positive');
    }
    rates.set(pair, { numerator, denominator });
  }
  return rates;
}

export function convertMinorUnits(
  amountMinor: bigint,
  sourceDigits: number,
  targetDigits: number,
  rate: ExchangeRate,
): bigint {
  const scaleDifference = targetDigits - sourceDigits;
  let numerator = amountMinor * rate.numerator;
  let denominator = rate.denominator;
  if (scaleDifference >= 0) {
    numerator *= 10n ** BigInt(scaleDifference);
  } else {
    denominator *= 10n ** BigInt(-scaleDifference);
  }
  return (2n * numerator + denominator) / (2n * denominator);
}
