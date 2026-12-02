const assert = require('node:assert/strict');
const { test } = require('node:test');
const { parseReconciliationMessage } = require('../dist/kafka/reconciliation-message');

function encode(message) {
  return Buffer.from(JSON.stringify(message));
}

const validMessage = {
  type: 'program.reconciled',
  programId: 'program-1',
  currency: 'EUR',
  snapshotVersion: '1',
  creditLimitMinor: '0',
  reservations: [{ invoiceId: 'invoice-1', amountMinor: '1' }],
};

test('parses a valid reconciliation and omits the message type', () => {
  assert.deepEqual(parseReconciliationMessage(encode(validMessage)), {
    programId: 'program-1',
    currency: 'EUR',
    snapshotVersion: '1',
    creditLimitMinor: '0',
    reservations: [{ invoiceId: 'invoice-1', status: 'RESERVED', amountMinor: '1' }],
  });
});

test('returns null for null and invalid JSON', () => {
  assert.equal(parseReconciliationMessage(null), null);
  assert.equal(parseReconciliationMessage(Buffer.from('{')), null);
});

test('rejects invalid fields and malformed reservations', () => {
  const invalidMessages = [
    { ...validMessage, type: 'other' },
    { ...validMessage, snapshotVersion: undefined },
    { ...validMessage, snapshotVersion: 1 },
    { ...validMessage, snapshotVersion: '0' },
    { ...validMessage, snapshotVersion: '-1' },
    { ...validMessage, snapshotVersion: '1\n' },
    { ...validMessage, snapshotVersion: '9223372036854775808' },
    { ...validMessage, programId: '  ' },
    { ...validMessage, programId: '..' },
    { ...validMessage, programId: '\ud800' },
    { ...validMessage, programId: 'program\0id' },
    { ...validMessage, programId: 'p'.repeat(101) },
    { ...validMessage, currency: 'eur' },
    { ...validMessage, currency: 'EURO' },
    { ...validMessage, currency: 'ZZZ' },
    { ...validMessage, creditLimitMinor: '-1' },
    { ...validMessage, creditLimitMinor: '9223372036854775808' },
    { ...validMessage, reservations: {} },
    { ...validMessage, reservations: [null] },
    { ...validMessage, reservations: [{ invoiceId: 'a', status: 'UNKNOWN', amountMinor: '100' }] },
    { ...validMessage, reservations: [{ invoiceId: '  ', amountMinor: '1' }] },
    { ...validMessage, reservations: [{ invoiceId: 'a', amountMinor: '0' }] },
    { ...validMessage, reservations: [{ invoiceId: 'a', amountMinor: '01.0' }] },
    { ...validMessage, reservations: [{ invoiceId: 'a', amountMinor: '9223372036854775808' }] },
    { ...validMessage, reservations: [
      { invoiceId: 'same', amountMinor: '1' },
      { invoiceId: 'same', amountMinor: '2' },
    ] },
  ];

  for (const message of invalidMessages) {
    assert.equal(parseReconciliationMessage(encode(message)), null, JSON.stringify(message));
  }
});

test('accepts explicit repayments without requiring an active amount', () => {
  const snapshot = parseReconciliationMessage(encode({
    ...validMessage,
    reservations: [{ invoiceId: 'invoice-1', status: 'REPAID' }],
  }));
  assert.deepEqual(snapshot.reservations, [{ invoiceId: 'invoice-1', status: 'REPAID' }]);
});

test('accepts explicit reserved status and the maximum positive PostgreSQL bigint', () => {
  const snapshot = parseReconciliationMessage(encode({
    ...validMessage,
    creditLimitMinor: '9223372036854775807',
    reservations: [{ invoiceId: 'invoice-1', status: 'RESERVED', amountMinor: '9223372036854775807' }],
  }));

  assert.deepEqual(snapshot, {
    programId: 'program-1',
    currency: 'EUR',
    snapshotVersion: '1',
    creditLimitMinor: '9223372036854775807',
    reservations: [{ invoiceId: 'invoice-1', status: 'RESERVED', amountMinor: '9223372036854775807' }],
  });
});

test('rejects duplicate invoice IDs across reserved and repaid entries', () => {
  const message = {
    ...validMessage,
    reservations: [
      { invoiceId: 'same', status: 'RESERVED', amountMinor: '1' },
      { invoiceId: 'same', status: 'REPAID' },
    ],
  };

  assert.equal(parseReconciliationMessage(encode(message)), null);
});

test('rejects invalid UTF-8 bytes inside an otherwise valid JSON string', () => {
  const message = encode({ ...validMessage, programId: 'x' });
  message[message.indexOf('"x"') + 1] = 0xff;
  assert.equal(parseReconciliationMessage(message), null);
});
