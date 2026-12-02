require('reflect-metadata');
const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { after, before, test } = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { inspect, promisify } = require('node:util');
const { Logger } = require('@nestjs/common');
const {
  AclOperationTypes, AclPermissionTypes, AclResourceTypes, Kafka, logLevel, Partitioners, ResourcePatternTypes,
} = require('kafkajs');
const { Pool } = require('pg');
const { createApplication } = require('../dist/app');
const { localDatabaseUrl, requiredEnvironment } = require('../dist/config');
const { migrate } = require('../dist/database/migrate');
const { ProgramsService } = require('../dist/programs/programs.service');

const runNode = promisify(execFile);
const databaseUrl = new URL(
  process.env.TEST_DATABASE_URL ?? localDatabaseUrl(),
);
const databaseName = 'capacity_test_' + randomUUID().replaceAll('-', '');
const administrator = new Pool({ connectionString: databaseUrl.href, connectionTimeoutMillis: 5_000 });
const apiToken = randomUUID();
const broker = process.env.TEST_KAFKA_BROKERS ?? '127.0.0.1:9092';
const kafkaOptions = { clientId: 'capacity-integration', brokers: broker.split(','), logLevel: logLevel.NOTHING };
const appPassword = requiredEnvironment('KAFKA_APP_PASSWORD');
const adminKafka = new Kafka({
  ...kafkaOptions,
  sasl: { mechanism: 'plain', username: 'admin', password: requiredEnvironment('KAFKA_ADMIN_PASSWORD') },
});
const treasuryKafka = new Kafka({
  ...kafkaOptions,
  sasl: { mechanism: 'plain', username: 'treasury', password: requiredEnvironment('KAFKA_TREASURY_PASSWORD') },
});
const kafkaAdmin = adminKafka.admin();
const producer = treasuryKafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
const topic = 'capacity-test-' + randomUUID();
const groupId = topic;

function allow(principal, resourceType, resourceName, operation) {
  return {
    principal: 'User:' + principal,
    resourceType,
    resourceName,
    resourcePatternType: ResourcePatternTypes.LITERAL,
    operation,
    host: '*',
    permissionType: AclPermissionTypes.ALLOW,
  };
}

const acl = [
  allow('treasury', AclResourceTypes.TOPIC, topic, AclOperationTypes.WRITE),
  allow('capacity', AclResourceTypes.TOPIC, topic, AclOperationTypes.READ),
  allow('capacity', AclResourceTypes.GROUP, groupId, AclOperationTypes.READ),
];
let topicCreated = false;
let databaseCreated = false;
let pool;
let app;
let baseUrl;

before(async () => {
  await administrator.query(`CREATE DATABASE "${databaseName}"`);
  databaseCreated = true;
  databaseUrl.pathname = '/' + databaseName;
  pool = new Pool({ connectionString: databaseUrl.href });
  await migrate(pool);

  await kafkaAdmin.connect();
  topicCreated = await kafkaAdmin.createTopics({
    topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
  });
  assert.equal(topicCreated, true);
  await kafkaAdmin.createAcls({ acl });
  await producer.connect();

  process.env.KAFKA_BROKERS = broker;
  process.env.KAFKA_TLS = 'false';
  process.env.KAFKA_USERNAME = 'capacity';
  process.env.KAFKA_PASSWORD = appPassword;
  process.env.KAFKA_TOPIC = topic;
  process.env.KAFKA_GROUP_ID = groupId;
  process.env.DATABASE_URL = databaseUrl.href;
  process.env.API_TOKEN = apiToken;
  process.env.EXCHANGE_RATES = JSON.stringify({
    'USD:EUR': '0.90', 'GBP:EUR': '0.9255', 'JPY:EUR': '0.001', 'CAD:EUR': '2',
  });
  await startTestApplication();
});

async function startTestApplication() {
  app = await createApplication();
  await app.listen(0, '127.0.0.1');
  baseUrl = await app.getUrl();
}

after(async () => {
  try {
    try {
      await app?.close();
    } finally {
      await Promise.all([pool?.end(), producer.disconnect()]);
    }
    if (databaseCreated) {
      await administrator.query(`DROP DATABASE "${databaseName}"`);
    }
    if (topicCreated) {
      await kafkaAdmin.deleteAcls({ filters: acl });
      await kafkaAdmin.deleteTopics({ topics: [topic] });
    }
  } finally {
    await Promise.all([administrator.end(), kafkaAdmin.disconnect()]);
  }
});

async function createProgram(limit = '1000') {
  const id = randomUUID();
  await pool.query(
    'INSERT INTO programs (id, currency, credit_limit_minor) VALUES ($1, $2, $3)',
    [id, 'EUR', limit],
  );
  return '/programs/' + id;
}

function request(path, { method = 'GET', body, token = apiToken, idempotencyKey } = {}) {
  const headers = {};
  if (method === 'POST' && idempotencyKey !== null) {
    headers['idempotency-key'] = idempotencyKey ?? randomUUID();
  }
  if (token) {
    headers.authorization = 'Bearer ' + token;
  }
  if (body !== undefined) {
    headers['content-type'] = 'application/json';
  }
  return fetch(baseUrl + path, { method, headers, body: JSON.stringify(body), signal: AbortSignal.timeout(5_000) });
}

function reserve(path, invoiceId, amount, currency = 'EUR', idempotencyKey) {
  return request(path + '/reservations', {
    method: 'POST',
    body: { invoiceId, amount, currency },
    idempotencyKey,
  });
}

async function assertAvailability(path, available) {
  const response = await request(path + '/availability');
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { currency: 'EUR', available });
}

test('reserves, reads available capacity, and releases without losing track of money', async () => {
  const path = await createProgram();
  const response = await reserve(path, 'A', '3.00');
  assert.equal(response.status, 201);
  assert.deepEqual(await response.json(), { invoiceId: 'A', amount: '3.00', currency: 'EUR' });
  await assertAvailability(path, '7.00');

  assert.equal((await reserve(path, 'A', '3.00')).status, 409);
  assert.equal((await reserve(path, 'B', '8.00')).status, 409);
  assert.equal((await reserve(path, 'B', '7.00')).status, 201);
  await assertAvailability(path, '0.00');
  const duplicate = await reserve(path, 'B', '7.00');
  assert.equal(duplicate.status, 409);
  assert.equal((await duplicate.json()).message, 'This invoice already has an active reservation');
  assert.equal((await request(path + '/reservations/B/release', { method: 'POST' })).status, 204);
  await assertAvailability(path, '7.00');
  assert.equal((await request(path + '/reservations/A/release', { method: 'POST' })).status, 204);
  await assertAvailability(path, '10.00');
  assert.equal((await request(path + '/reservations/A/release', { method: 'POST' })).status, 204);
  await assertAvailability(path, '10.00');
});

test('returns 404 for an unknown reservation and accepts the same release key after reserve', async () => {
  const path = await createProgram();
  const idempotencyKey = randomUUID();
  const release = () => request(path + '/reservations/A/release', { method: 'POST', idempotencyKey });
  const missing = await release();
  assert.equal(missing.status, 404);
  assert.equal((await missing.json()).message, 'Reservation not found');
  await assertAvailability(path, '10.00');

  assert.equal((await reserve(path, 'A', '3.00')).status, 201);
  await assertAvailability(path, '7.00');
  assert.equal((await release()).status, 204);
  assert.equal((await release()).status, 204);
  await assertAvailability(path, '10.00');
});

test('accepts just one of two concurrent reservations against the same limit', async () => {
  const path = await createProgram();
  const responses = await Promise.all([reserve(path, 'A', '7.00'), reserve(path, 'B', '7.00')]);
  assert.deepEqual(responses.map((response) => response.status).sort(), [201, 409]);
  await assertAvailability(path, '3.00');
});

test('deducts capacity only once when two requests reserve the same invoice', async () => {
  const path = await createProgram();
  const responses = await Promise.all([reserve(path, 'A', '3.00'), reserve(path, 'A', '3.00')]);
  assert.deepEqual(responses.map((response) => response.status).sort(), [201, 409]);
  await assertAvailability(path, '7.00');
});

test('rejects all three routes when the token is missing or invalid', async () => {
  const path = await createProgram();
  for (const token of [null, 'incorrect-token']) {
    const denied = await request(path + '/availability', { token });
    assert.equal(denied.status, 401);
    assert.equal(denied.headers.get('www-authenticate'), 'Bearer');
    assert.equal((await request(path + '/reservations', {
      method: 'POST',
      token,
      body: { invoiceId: 'A', amount: '1.00', currency: 'EUR' },
    })).status, 401);
    assert.equal((await request(path + '/reservations/A/release', { method: 'POST', token })).status, 401);
  }
  await assertAvailability(path, '10.00');
});

test('rejects an invalid amount and reports an unknown program', async () => {
  const path = await createProgram();
  assert.equal((await reserve(path, 'A', '0.00')).status, 400);
  assert.equal((await reserve(path, 'A', '1.00', 'ZZZ')).status, 400);
  assert.equal((await reserve(path, 'A', '1.00', 'EUR', null)).status, 400);
  assert.equal((await reserve(path, 'A', '1.00', 'EUR', 'invalid key')).status, 400);
  assert.equal((await request(path + '/reservations/A/release', {
    method: 'POST', idempotencyKey: null,
  })).status, 400);
  assert.equal((await reserve(path, 'A', '0.001')).status, 400);
  for (const invoiceId of ['A\u0000B', '.', '..', '\ud800']) {
    assert.equal((await reserve(path, invoiceId, '1.00')).status, 400);
  }
  assert.equal((await reserve(path, 'x'.repeat(101), '1.00')).status, 400);
  const maxLengthId = 'x'.repeat(100);
  assert.equal((await reserve(path, maxLengthId, '1.00')).status, 201);
  assert.equal((await request(path + '/reservations/' + maxLengthId + '/release', {
    method: 'POST',
  })).status, 204);
  assert.equal((await request('/programs/%ZZ/availability')).status, 400);
  assert.equal((await request('/programs/' + 'x'.repeat(101) + '/availability')).status, 414);
  const unicodeInvoice = 'invoice-😀';
  assert.equal((await reserve(path, unicodeInvoice, '1.00')).status, 201);
  assert.equal((await request(path + '/reservations/' + encodeURIComponent(unicodeInvoice) + '/release', {
    method: 'POST',
  })).status, 204);
  assert.equal((await request('/programs/%20/availability')).status, 400);
  assert.equal((await request(path + '/reservations/%20/release', { method: 'POST' })).status, 400);
  const malformed = await fetch(baseUrl + path + '/reservations', {
    method: 'POST',
    headers: { authorization: 'Bearer ' + apiToken, 'content-type': 'application/json' },
    body: '{',
  });
  assert.equal(malformed.status, 400);
  await assertAvailability(path, '10.00');
  const unknown = '/programs/' + randomUUID();
  assert.equal((await request(unknown + '/availability')).status, 404);
  assert.equal((await reserve(unknown, 'A', '1.00')).status, 404);
  assert.equal((await request(unknown + '/reservations/A/release', { method: 'POST' })).status, 404);
});

test('reserves and releases the converted amount in the program currency', async () => {
  const path = await createProgram();
  const reservation = await reserve(path, 'A', '10.00', 'USD');
  assert.equal(reservation.status, 201);
  assert.deepEqual(await reservation.json(), { invoiceId: 'A', amount: '9.00', currency: 'EUR' });
  await assertAvailability(path, '1.00');

  const { rows } = await pool.query(
    'SELECT amount_minor FROM reservations WHERE program_id = $1 AND invoice_id = $2',
    [path.split('/').at(-1), 'A'],
  );
  assert.equal(rows[0].amount_minor, '900');
  assert.equal((await request(path + '/reservations/A/release', { method: 'POST' })).status, 204);
  await assertAvailability(path, '10.00');
});

test('supports the exact PostgreSQL bigint limit in the HTTP amount contract', async () => {
  const maximum = '92233720368547758.07';
  const path = await createProgram('9223372036854775807');
  assert.equal((await reserve(path, 'A', '92233720368547758.08')).status, 400);
  await assertAvailability(path, maximum);
  const reservation = await reserve(path, 'A', maximum);
  assert.equal(reservation.status, 201);
  assert.equal((await reservation.json()).amount, maximum);
  await assertAvailability(path, '0.00');
  assert.equal((await request(path + '/reservations/A/release', { method: 'POST' })).status, 204);
  await assertAvailability(path, maximum);
});

test('rounds converted amounts half up and rejects missing rates', async () => {
  const path = await createProgram();
  const unavailable = await reserve(path, 'A', '3.00', 'AUD');
  assert.equal(unavailable.status, 422);
  assert.equal((await reserve(path, 'A', '1', 'JPY')).status, 422);
  assert.equal((await reserve(path, 'A', '92233720368547758.07', 'CAD')).status, 422);
  await assertAvailability(path, '10.00');

  const rounded = await reserve(path, 'A', '10.00', 'GBP');
  assert.equal(rounded.status, 201);
  assert.deepEqual(await rounded.json(), { invoiceId: 'A', amount: '9.26', currency: 'EUR' });
  await assertAvailability(path, '0.74');
});

async function publishAndWait(key, value) {
  const [delivery] = await producer.send({ topic, messages: [{ key, value }] });
  await waitForOffset(BigInt(delivery.baseOffset) + 1n);
  return delivery.baseOffset;
}

async function waitForOffset(expectedOffset) {
  const deadline = Date.now() + 15_000;
  do {
    const [result] = await kafkaAdmin.fetchOffsets({ groupId, topics: [topic] });
    const partition = result.partitions.find((entry) => entry.partition === 0);
    if (partition && BigInt(partition.offset) >= expectedOffset) {
      return;
    }
    await delay(50);
  } while (Date.now() < deadline);
  assert.fail('The Kafka consumer did not commit the message offset');
}

test('reconciles a full program through Kafka and exposes the new state through HTTP', async () => {
  const programId = randomUUID();
  const path = '/programs/' + programId;
  const snapshot = {
    type: 'program.reconciled',
    snapshotVersion: '1',
    programId,
    currency: 'EUR',
    creditLimitMinor: '1000',
    reservations: [
      { invoiceId: 'A', amountMinor: '300' },
      { invoiceId: 'B', amountMinor: '200' },
    ],
  };

  assert.equal((await request(path + '/availability')).status, 404);
  await publishAndWait(programId, JSON.stringify(snapshot));
  await assertAvailability(path, '5.00');

  const updated = JSON.stringify({
    ...snapshot,
    snapshotVersion: '2',
    creditLimitMinor: '1200',
    reservations: [snapshot.reservations[0], { invoiceId: 'B', status: 'REPAID' }],
  });
  await publishAndWait(programId, updated);
  await assertAvailability(path, '9.00');
  await publishAndWait(programId, updated);
  await assertAvailability(path, '9.00');

  const malformedOffset = await publishAndWait(programId, '{invalid');
  await publishAndWait('different-program', JSON.stringify({
    ...snapshot,
    creditLimitMinor: '1500',
    reservations: [snapshot.reservations[0]],
  }));
  await publishAndWait(programId, JSON.stringify({
    ...snapshot,
    reservations: [
      { invoiceId: '\ud800', amountMinor: '1' },
      { invoiceId: '\ud801', amountMinor: '1' },
    ],
  }));
  await assertAvailability(path, '9.00');
  const rejectedOffset = await publishAndWait(programId, JSON.stringify({
    ...snapshot, snapshotVersion: '3', creditLimitMinor: '1500', reservations: [],
  }));
  const { rows: rejections } = await pool.query(
    `SELECT record_offset, reason, invoice_ids FROM reconciliation_rejections
     WHERE topic = $1 AND record_offset = ANY($2::bigint[]) ORDER BY record_offset`,
    [topic, [malformedOffset, rejectedOffset]],
  );
  assert.deepEqual(rejections, [
    { record_offset: malformedOffset, reason: 'invalid_message', invoice_ids: [] },
    { record_offset: rejectedOffset, reason: 'missing_active_invoices', invoice_ids: ['A'] },
  ]);
  await assertAvailability(path, '9.00');
  await publishAndWait(programId, JSON.stringify({
    ...snapshot, snapshotVersion: '4', creditLimitMinor: '200', reservations: [snapshot.reservations[0]],
  }));
  await assertAvailability(path, '0.00');
  assert.equal((await reserve(path, 'C', '0.01')).status, 409);
  await publishAndWait(programId, JSON.stringify({
    ...snapshot,
    snapshotVersion: '5',
    creditLimitMinor: '1200',
    reservations: [{ invoiceId: 'A', status: 'REPAID' }],
  }));
  await assertAvailability(path, '12.00');
});

test('an accepted newer snapshot can correct the amount held by an active invoice', async () => {
  const path = await createProgram();
  const programId = path.split('/').at(-1);
  assert.equal((await reserve(path, 'A', '7.00')).status, 201);
  await assertAvailability(path, '3.00');
  await publishAndWait(programId, JSON.stringify({
    type: 'program.reconciled', snapshotVersion: '1', programId, currency: 'EUR', creditLimitMinor: '1000',
    reservations: [{ invoiceId: 'A', status: 'RESERVED', amountMinor: '300' }],
  }));
  await assertAvailability(path, '7.00');
});

test('same and older snapshot versions delivered at new Kafka offsets do not overwrite changes', async () => {
  const programId = randomUUID();
  const path = '/programs/' + programId;
  const snapshot = {
    type: 'program.reconciled',
    programId,
    snapshotVersion: '42',
    currency: 'EUR',
    creditLimitMinor: '1000',
    reservations: [{ invoiceId: 'A', amountMinor: '300' }, { invoiceId: 'B', amountMinor: '200' }],
  };
  await publishAndWait(programId, JSON.stringify(snapshot));
  assert.equal((await request(path + '/reservations/B/release', { method: 'POST' })).status, 204);
  await assertAvailability(path, '7.00');

  const duplicate = await publishAndWait(programId, JSON.stringify({
    ...snapshot,
    creditLimitMinor: '01000',
    reservations: [
      { invoiceId: 'B', status: 'RESERVED', amountMinor: '0200' },
      { invoiceId: 'A', status: 'RESERVED', amountMinor: '300' },
    ],
  }));
  await assertAvailability(path, '7.00');
  const stale = await publishAndWait(programId, JSON.stringify({
    ...snapshot, snapshotVersion: '41', creditLimitMinor: '2000',
  }));
  await assertAvailability(path, '7.00');

  const conflict = await publishAndWait(programId, JSON.stringify({ ...snapshot, creditLimitMinor: '1500' }));
  await assertAvailability(path, '7.00');
  const { rows } = await pool.query(
    `SELECT record_offset, reason FROM reconciliation_rejections
     WHERE topic = $1 AND record_offset = ANY($2::bigint[])`,
    [topic, [duplicate, stale, conflict]],
  );
  assert.deepEqual(rows, [{ record_offset: conflict, reason: 'snapshot_version_conflict' }]);

  await publishAndWait(programId, JSON.stringify({
    ...snapshot, snapshotVersion: '43', creditLimitMinor: '1200', reservations: [snapshot.reservations[0]],
  }));
  await assertAvailability(path, '9.00');
});

test('keeps repaid invoices closed across HTTP, newer snapshots, and omitted entries', async () => {
  const programId = randomUUID();
  const path = '/programs/' + programId;
  const snapshot = {
    type: 'program.reconciled',
    programId,
    snapshotVersion: '1',
    currency: 'EUR',
    creditLimitMinor: '1000',
    reservations: [
      { invoiceId: 'A', status: 'RESERVED', amountMinor: '300' },
      { invoiceId: 'B', status: 'RESERVED', amountMinor: '200' },
      { invoiceId: 'C', status: 'REPAID' },
    ],
  };
  await publishAndWait(programId, JSON.stringify(snapshot));
  assert.equal((await request(path + '/reservations/B/release', { method: 'POST' })).status, 204);
  await assertAvailability(path, '7.00');

  const offset = await publishAndWait(programId, JSON.stringify({
    ...snapshot, snapshotVersion: '2', creditLimitMinor: '1200',
  }));
  const { rows } = await pool.query(
    'SELECT reason, invoice_ids FROM reconciliation_rejections WHERE topic = $1 AND record_offset = $2',
    [topic, offset],
  );
  assert.deepEqual(rows, [{ reason: 'repaid_invoices_reserved', invoice_ids: ['B'] }]);
  await assertAvailability(path, '7.00');

  await publishAndWait(programId, JSON.stringify({
    ...snapshot, snapshotVersion: '3', creditLimitMinor: '1200',
    reservations: [snapshot.reservations[0], { invoiceId: 'B', status: 'REPAID' }],
  }));
  await assertAvailability(path, '9.00');
  assert.equal((await reserve(path, 'C', '1.00')).status, 409);
  const reopened = await publishAndWait(programId, JSON.stringify({
    ...snapshot, snapshotVersion: '4', creditLimitMinor: '1500',
    reservations: [snapshot.reservations[0], { invoiceId: 'C', amountMinor: '100' }],
  }));
  const rejection = await pool.query(
    'SELECT reason, invoice_ids FROM reconciliation_rejections WHERE topic = $1 AND record_offset = $2',
    [topic, reopened],
  );
  assert.deepEqual(rejection.rows, [{ reason: 'repaid_invoices_reserved', invoice_ids: ['C'] }]);
  await assertAvailability(path, '9.00');
});

test('rejects missing and invalid credentials and denies the capacity consumer write access', async () => {
  const anonymous = new Kafka({ ...kafkaOptions, retry: { retries: 0 } });
  const wrongCredentials = new Kafka({
    ...kafkaOptions,
    retry: { retries: 0 },
    sasl: { mechanism: 'plain', username: 'treasury', password: randomUUID() },
  });
  const reader = new Kafka({
    ...kafkaOptions,
    retry: { retries: 0 },
    sasl: { mechanism: 'plain', username: 'capacity', password: appPassword },
  });
  const makeProducer = (client) => client.producer({
    allowAutoTopicCreation: false,
    createPartitioner: Partitioners.DefaultPartitioner,
  });
  const messages = [{ key: 'denied', value: 'must not be written' }];
  const anonymousProducer = makeProducer(anonymous);
  const invalidProducer = makeProducer(wrongCredentials);
  const readerProducer = makeProducer(reader);
  const before = await kafkaAdmin.fetchTopicOffsets(topic);
  try {
    await assert.rejects(async () => {
      await anonymousProducer.connect();
      await anonymousProducer.send({ topic, messages });
    });
    await assert.rejects(async () => {
      await invalidProducer.connect();
      await invalidProducer.send({ topic, messages });
    });
    await readerProducer.connect();
    await assert.rejects(readerProducer.send({ topic, messages }), { type: 'TOPIC_AUTHORIZATION_FAILED' });
    assert.deepEqual(await kafkaAdmin.fetchTopicOffsets(topic), before);
  } finally {
    await Promise.all([anonymousProducer.disconnect(), invalidProducer.disconnect(), readerProducer.disconnect()]);
  }
});

test('serializes an HTTP reserve with a reconciliation that lowers the same program limit', async () => {
  const path = await createProgram();
  const programId = path.split('/').at(-1);
  const [reservation] = await Promise.all([
    reserve(path, 'A', '7.00'),
    publishAndWait(programId, JSON.stringify({
      type: 'program.reconciled', snapshotVersion: '1', programId, currency: 'EUR', creditLimitMinor: '500', reservations: [],
    })),
  ]);
  assert.ok([201, 409].includes(reservation.status));
  await assertAvailability(path, reservation.status === 201 ? '3.00' : '5.00');
});

test('still accepts reservations against the old limit after rejecting an incomplete lower limit', async () => {
  const path = await createProgram();
  const programId = path.split('/').at(-1);
  assert.equal((await reserve(path, 'A', '7.00')).status, 201);
  const offset = await publishAndWait(programId, JSON.stringify({
    type: 'program.reconciled', snapshotVersion: '1', programId, currency: 'EUR', creditLimitMinor: '500', reservations: [],
  }));
  const { rows } = await pool.query(
    'SELECT reason, invoice_ids FROM reconciliation_rejections WHERE topic = $1 AND record_offset = $2',
    [topic, offset],
  );
  assert.deepEqual(rows, [{ reason: 'missing_active_invoices', invoice_ids: ['A'] }]);
  await assertAvailability(path, '3.00');
  assert.equal((await reserve(path, 'B', '3.00')).status, 201);
  await assertAvailability(path, '0.00');
});

test('rejects a malformed Kafka key even if decoding it produces the program ID', async () => {
  const programId = randomUUID() + '-�';
  const path = '/programs/' + encodeURIComponent(programId);
  const malformedKey = Buffer.concat([Buffer.from(programId.slice(0, -1)), Buffer.from([0xff])]);
  const snapshot = JSON.stringify({
    type: 'program.reconciled', snapshotVersion: '1', programId, currency: 'EUR', creditLimitMinor: '1000', reservations: [],
  });
  const offset = await publishAndWait(malformedKey, snapshot);
  const { rows } = await pool.query(
    'SELECT reason FROM reconciliation_rejections WHERE topic = $1 AND record_offset = $2',
    [topic, offset],
  );
  assert.deepEqual(rows, [{ reason: 'invalid_message' }]);
  assert.equal((await request(path + '/availability')).status, 404);

  await publishAndWait(programId, snapshot);
  await assertAvailability(path, '10.00');
});

test('retries a rejected PostgreSQL write before acknowledging the Kafka record', async () => {
  const programId = randomUUID();
  await pool.query(`
    ALTER TABLE programs ADD CONSTRAINT temporary_test_limit
    CHECK (credit_limit_minor <> 1600)
  `);
  let expectedOffset;
  try {
    const [delivery] = await producer.send({
      topic,
      messages: [{
        key: programId,
        value: JSON.stringify({
          type: 'program.reconciled', snapshotVersion: '1', programId, currency: 'EUR', creditLimitMinor: '1600', reservations: [],
        }),
      }],
    });
    expectedOffset = BigInt(delivery.baseOffset) + 1n;
    await delay(400);
    const [position] = await kafkaAdmin.fetchOffsets({ groupId, topics: [topic] });
    assert.ok(BigInt(position.partitions[0].offset) < expectedOffset);
    assert.equal((await request('/programs/' + programId + '/availability')).status, 404);
  } finally {
    await pool.query('ALTER TABLE programs DROP CONSTRAINT temporary_test_limit');
  }
  await waitForOffset(expectedOffset);
  await assertAvailability('/programs/' + programId, '16.00');
});

test('a failure after committing a snapshot and before Kafka acknowledgment preserves later writes', async () => {
  const programId = randomUUID();
  const path = '/programs/' + programId;
  const service = app.get(ProgramsService);
  const original = service.applyReconciliation.bind(service);
  const committed = Promise.withResolvers();
  const resume = Promise.withResolvers();
  let simulateFailure = true;

  service.applyReconciliation = async (snapshot, position) => {
    const result = await original(snapshot, position);
    if (snapshot.programId === programId && simulateFailure) {
      simulateFailure = false;
      committed.resolve();
      await resume.promise;
      throw new Error('Simulated failure before broker acknowledgment');
    }
    return result;
  };

  try {
    const [delivery] = await producer.send({
      topic,
      messages: [{
        key: programId,
        value: JSON.stringify({
          type: 'program.reconciled', snapshotVersion: '1', programId, currency: 'EUR', creditLimitMinor: '1000', reservations: [],
        }),
      }],
    });
    const expectedOffset = BigInt(delivery.baseOffset) + 1n;
    await Promise.race([
      committed.promise,
      delay(8_000, undefined, { ref: false }).then(() => assert.fail('Snapshot did not reach the commit point')),
    ]);
    const [position] = await kafkaAdmin.fetchOffsets({ groupId, topics: [topic] });
    assert.ok(BigInt(position.partitions[0].offset) < expectedOffset);
    assert.equal((await reserve(path, 'A', '3.00')).status, 201);
    resume.resolve();
    await waitForOffset(expectedOffset);
    await assertAvailability(path, '7.00');
  } finally {
    resume.resolve();
    service.applyReconciliation = original;
  }
});

test('replaying Kafka offsets preserves newer HTTP reservations and releases', async () => {
  const reserveProgram = randomUUID();
  const releaseProgram = randomUUID();
  const reservePath = '/programs/' + reserveProgram;
  const releasePath = '/programs/' + releaseProgram;
  const base = { type: 'program.reconciled', snapshotVersion: '1', currency: 'EUR', creditLimitMinor: '1000' };
  const firstOffset = await publishAndWait(reserveProgram, JSON.stringify({
    ...base, programId: reserveProgram, reservations: [],
  }));
  await publishAndWait(releaseProgram, JSON.stringify({
    ...base, programId: releaseProgram,
    reservations: [{ invoiceId: 'A', status: 'RESERVED', amountMinor: '300' }],
  }));
  const lastOffset = await publishAndWait(releaseProgram, JSON.stringify({
    ...base, programId: releaseProgram, snapshotVersion: '2', creditLimitMinor: '1500', reservations: [],
  }));

  assert.equal((await reserve(reservePath, 'A', '3.00')).status, 201);
  assert.equal((await request(releasePath + '/reservations/A/release', { method: 'POST' })).status, 204);
  await assertAvailability(reservePath, '7.00');
  await assertAvailability(releasePath, '10.00');

  await app.close();
  app = undefined;
  await kafkaAdmin.setOffsets({ groupId, topic, partitions: [{ partition: 0, offset: firstOffset }] });
  const [reset] = await kafkaAdmin.fetchOffsets({ groupId, topics: [topic] });
  assert.equal(reset.partitions[0].offset, firstOffset);
  await startTestApplication();
  await waitForOffset(BigInt(lastOffset) + 1n);
  await assertAvailability(reservePath, '7.00');
  await assertAvailability(releasePath, '10.00');
});

test('replays successful write responses after restart without repeating the mutation', async () => {
  const path = await createProgram();
  const reserveKey = randomUUID();
  const releaseKey = randomUUID();
  const [original, concurrentRetry] = await Promise.all([
    reserve(path, 'A', '3.00', 'EUR', reserveKey),
    reserve(path, 'A', '3.0', 'EUR', reserveKey),
  ]);
  assert.equal(original.status, 201);
  assert.equal(concurrentRetry.status, 201);
  await assertAvailability(path, '7.00');

  await app.close();
  app = undefined;
  await startTestApplication();

  const replay = await reserve(path, 'A', '3.00', 'EUR', reserveKey);
  assert.equal(replay.status, 201);
  assert.deepEqual(await replay.json(), { invoiceId: 'A', currency: 'EUR', amount: '3.00' });
  assert.equal((await reserve(path, 'A', '4.00', 'EUR', reserveKey)).status, 409);
  assert.equal((await request(path + '/reservations/A/release', {
    method: 'POST', idempotencyKey: reserveKey,
  })).status, 409);
  await assertAvailability(path, '7.00');

  const release = () => request(path + '/reservations/A/release', {
    method: 'POST', idempotencyKey: releaseKey,
  });
  assert.equal((await release()).status, 204);
  await assertAvailability(path, '10.00');
  assert.equal((await reserve(path, 'A', '3.00', 'EUR', reserveKey)).status, 201);
  await assertAvailability(path, '10.00');
  const newReservation = await reserve(path, 'A', '2.00');
  assert.equal(newReservation.status, 409);
  assert.equal((await newReservation.json()).message, 'This invoice has already been repaid');
  assert.equal((await release()).status, 204);
  await assertAvailability(path, '10.00');
});

test('rolls back on a response write failure and excludes row data from database error logs', async (t) => {
  const log = t.mock.method(Logger, 'error', () => {});
  const path = await createProgram();
  const programId = path.split('/').at(-1);
  const requestKey = 'fail-saving-receipt';
  await pool.query(`
    ALTER TABLE http_idempotency ADD CONSTRAINT temporary_test_receipt
    CHECK (request_key <> 'fail-saving-receipt')
  `);
  try {
    const response = await reserve(path, 'A', '3.00', 'EUR', requestKey);
    assert.equal(response.status, 500);
    assert.equal((await response.json()).message, 'Internal Server Error');
    const requestId = response.headers.get('x-request-id');
    assert.match(requestId, /^[0-9a-f-]{36}$/);
    const entries = log.mock.calls.map((call) => call.arguments[0]);
    assert.deepEqual(entries, [{ event: 'database_error', code: '23514', requestId }]);
    assert.doesNotMatch(inspect(entries), /Failing row|fail-saving-receipt|temporary_test_receipt/);
    await assertAvailability(path, '10.00');
    const { rows } = await pool.query(
      'SELECT 1 FROM http_idempotency WHERE program_id = $1 AND request_key = $2',
      [programId, requestKey],
    );
    assert.deepEqual(rows, []);
  } finally {
    await pool.query('ALTER TABLE http_idempotency DROP CONSTRAINT temporary_test_receipt');
  }
  assert.equal((await reserve(path, 'A', '3.00', 'EUR', requestKey)).status, 201);
  await assertAvailability(path, '7.00');
});

test('bounds program lock waits and allows the same reservation to retry', async () => {
  const path = await createProgram();
  const programId = path.split('/').at(-1);
  const requestKey = randomUUID();
  const blocker = await pool.connect();
  try {
    await blocker.query('BEGIN');
    await blocker.query('SELECT id FROM programs WHERE id = $1 FOR UPDATE', [programId]);
    const response = await reserve(path, 'A', '3.00', 'EUR', requestKey);
    assert.equal(response.status, 503);
    assert.equal((await response.json()).message, 'Database unavailable');
  } finally {
    try {
      await blocker.query('ROLLBACK');
    } finally {
      blocker.release();
    }
  }
  await assertAvailability(path, '10.00');
  assert.equal((await reserve(path, 'A', '3.00', 'EUR', requestKey)).status, 201);
  await assertAvailability(path, '7.00');
});

test('exits with an error when Kafka is missing or denies the consumer group', async () => {
  const env = { ...process.env, HOST: '127.0.0.1', PORT: '0' };
  const withoutBrokers = { ...env };
  delete withoutBrokers.KAFKA_BROKERS;
  const launch = (childEnv) => runNode(process.execPath, ['dist/main.js'], { env: childEnv, timeout: 12_000 });

  await assert.rejects(launch(withoutBrokers), (error) => {
    assert.equal(error.code, 1);
    assert.match(error.stderr, /KAFKA_BROKERS must be set/);
    assert.doesNotMatch(error.stdout, /application successfully started/i);
    return true;
  });
  await assert.rejects(launch({ ...env, KAFKA_GROUP_ID: 'not-authorized-' + randomUUID() }), (error) => {
    assert.equal(error.code, 1);
    assert.match(error.stderr, /group coordinator|group authorization/i);
    assert.doesNotMatch(error.stdout, /application successfully started/i);
    return true;
  });
});

test('returns 503 instead of exposing database connection errors', async () => {
  await app.close();
  app = undefined;
  process.env.DATABASE_URL = 'postgresql://unused@127.0.0.1:1/unreachable';
  await startTestApplication();

  const path = '/programs/unavailable';
  const responses = await Promise.all([
    request(path + '/availability'),
    reserve(path, 'A', '1.00'),
    request(path + '/reservations/A/release', { method: 'POST' }),
  ]);
  assert.deepEqual(responses.map((response) => response.status), [503, 503, 503]);
  const body = await responses[0].json();
  assert.equal(body.message, 'Database unavailable');
});
