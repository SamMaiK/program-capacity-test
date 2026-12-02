const assert = require('node:assert/strict');
const { test } = require('node:test');
const { convertMinorUnits, parseExchangeRates } = require('../dist/programs/exchange-rates');

test('parses rates and converts USD minor units to EUR minor units', () => {
  const rates = parseExchangeRates('{"USD:EUR":"0.90"}');
  assert.deepEqual(rates.get('USD:EUR'), { numerator: 90n, denominator: 100n });
  assert.equal(convertMinorUnits(1234n, 2, 2, rates.get('USD:EUR')), 1111n);
});

test('rounds below a half down and an equal half up', () => {
  const rate = { numerator: 1n, denominator: 1n };
  assert.equal(convertMinorUnits(1n, 2, 1, rate), 0n);
  assert.equal(convertMinorUnits(5n, 2, 1, rate), 1n);
});

test('supports different source and target decimal digits', () => {
  assert.equal(convertMinorUnits(123n, 0, 2, { numerator: 1n, denominator: 1n }), 12300n);
  assert.equal(convertMinorUnits(12345n, 3, 2, { numerator: 2n, denominator: 1n }), 2469n);
});

test('returns an empty map for unset or empty configuration', () => {
  assert.equal(parseExchangeRates(undefined).size, 0);
  assert.equal(parseExchangeRates('  ').size, 0);
});

test('rejects malformed configuration without echoing its contents', () => {
  for (const value of ['not-json', '[]', 'null', '{"usd:EUR":"0.90"}', '{"ZZZ:EUR":"0.90"}', '{"USD:ZZZ":"0.90"}', '{"USD:EUR":0.9}', '{"USD:EUR":"0"}', '{"USD:EUR":"1e3"}', '{"USD:EUR":"' + '1'.repeat(33) + '"}']) {
    assert.throws(() => parseExchangeRates(value), (error) => {
      assert.match(error.message, /EXCHANGE_RATES/);
      assert.equal(error.message.includes(value), false);
      return true;
    });
  }
});
