const assert = require('node:assert/strict');
const { test } = require('node:test');
const { isDatabaseUnavailable } = require('../dist/database/http-database-failure.filter');

test('only maps aggregate errors to an outage when every cause is temporary', () => {
  const refusal = Object.assign(new Error('Connection refused'), { code: 'ECONNREFUSED' });
  const timeout = Object.assign(new Error('Connection timed out'), { code: 'ETIMEDOUT' });
  const unknown = Object.assign(new Error('Database constraint failed'), { code: '23505' });

  assert.equal(isDatabaseUnavailable(new AggregateError([refusal, timeout])), true);
  assert.equal(isDatabaseUnavailable(new AggregateError([refusal, unknown])), false);
  assert.equal(isDatabaseUnavailable(new AggregateError([])), false);
});
