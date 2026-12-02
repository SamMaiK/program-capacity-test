import { isCurrency, MAX_MINOR_AMOUNT } from '../programs/amounts';
import { isIdentifier } from '../programs/identifiers';
import type { ReconciliationSnapshot } from '../programs/programs.service';

const decoder = new TextDecoder('utf-8', { fatal: true });

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isUnsignedBigintString(value: unknown, allowZero: boolean): value is string {
  if (typeof value !== 'string' || value.length === 0 || value.length > 19 || /\D/.test(value)) {
    return false;
  }
  const amount = BigInt(value);
  return amount <= MAX_MINOR_AMOUNT && (allowZero || amount > 0n);
}

export function parseReconciliationMessage(value: Buffer | null): ReconciliationSnapshot | null {
  if (value === null) {
    return null;
  }

  let message: unknown;
  try {
    message = JSON.parse(decoder.decode(value));
  } catch {
    return null;
  }

  if (!isRecord(message)
    || message.type !== 'program.reconciled'
    || !isIdentifier(message.programId)
    || !isCurrency(message.currency)
    || !isUnsignedBigintString(message.snapshotVersion, false)
    || !isUnsignedBigintString(message.creditLimitMinor, true)
    || !Array.isArray(message.reservations)) {
    return null;
  }

  const invoiceIds = new Set<string>();
  const reservations: ReconciliationSnapshot['reservations'] = [];
  for (const entry of message.reservations) {
    if (!isRecord(entry)
      || !isIdentifier(entry.invoiceId)
      || invoiceIds.has(entry.invoiceId)) {
      return null;
    }
    invoiceIds.add(entry.invoiceId);
    if (entry.status === 'REPAID') {
      reservations.push({ invoiceId: entry.invoiceId, status: 'REPAID' });
    } else if ((entry.status === undefined || entry.status === 'RESERVED') && isUnsignedBigintString(entry.amountMinor, false)) {
      reservations.push({ invoiceId: entry.invoiceId, status: 'RESERVED', amountMinor: entry.amountMinor });
    } else {
      return null;
    }
  }

  return {
    programId: message.programId,
    currency: message.currency,
    snapshotVersion: message.snapshotVersion,
    creditLimitMinor: message.creditLimitMinor,
    reservations,
  };
}
