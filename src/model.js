// The DDL below is copied in README.md ("Table"). Keep the two the same.
const TABLE = 'throttle_jobs';
const MAX_BATCH = 10_000; // six bind params per job, and Postgres takes 65,535 per statement
const DUE = `status = 'P' AND (start_after IS NULL OR start_after <= now())`;

// A schema can't be a bind param, so it is checked here, then quoted (it may be a reserved word).
function tableName(schema) {
  if (schema == null) return TABLE;
  if (typeof schema !== 'string' || !/^[a-z0-9_]{1,63}$/.test(schema)) {
    throw new Error(`pg-throttle: invalid schema "${String(schema)}" (a-z 0-9 _, max 63 chars)`);
  }
  return `"${schema}".${TABLE}`;
}

// Constraint and index names take no schema: they live in the table's.
const ddl = table => `
  CREATE TABLE IF NOT EXISTS ${table} (
    id           bigserial   NOT NULL PRIMARY KEY,
    topic        text        NOT NULL DEFAULT 'DEFAULT',
    scope        text,
    data         jsonb       NOT NULL DEFAULT '{}',
    priority     smallint    NOT NULL DEFAULT 0,
    status       char(1)     NOT NULL DEFAULT 'P',
    retry_count  smallint    NOT NULL DEFAULT 0,
    start_after  timestamptz,
    result       jsonb,
    batch_id     uuid,
    created_at   timestamptz NOT NULL DEFAULT now(),
    started_at   timestamptz,
    completed_at timestamptz,
    CONSTRAINT ${TABLE}_topic_chk  CHECK (topic ~ '^[A-Z0-9_.:-]{1,64}$'),
    CONSTRAINT ${TABLE}_scope_chk  CHECK (scope IS NULL OR scope ~ '^[A-Z0-9_.:-]{1,64}$'),
    CONSTRAINT ${TABLE}_status_chk CHECK (status IN ('P','R','C','F')),
    CONSTRAINT ${TABLE}_retry_chk  CHECK (retry_count >= 0)
  );
  CREATE INDEX IF NOT EXISTS ${TABLE}_claim_idx
    ON ${table} (topic, priority DESC, created_at, id) WHERE status = 'P';
  CREATE INDEX IF NOT EXISTS ${TABLE}_scope_idx
    ON ${table} (topic, scope, priority DESC, created_at, id) WHERE status = 'P';
  CREATE INDEX IF NOT EXISTS ${TABLE}_recover_idx
    ON ${table} (topic) WHERE status = 'R';
`;

// async, so that an invalid schema rejects instead of throwing
async function setup(db, { schema } = {}) {
  return db.query(ddl(tableName(schema)));
}

function toJob(row) {
  return {
    id: String(row.id),
    topic: row.topic,
    scope: row.scope,
    data: row.data,
    priority: row.priority,
    status: row.status,
    retryCount: row.retry_count,
    startAfter: row.start_after,
    result: row.result,
    batchId: row.batch_id,
    createdAt: row.created_at,
    startedAt: row.started_at,
    completedAt: row.completed_at,
  };
}

// jsonb refuses \u0000 and half of a surrogate pair (a string cut mid-emoji). JSON.stringify writes both as these
// escapes. The first alternative matches an escaped backslash, so a literal "\u0000" in the text is left alone.
const PG_UNSAFE = /\\\\|\\u(?:0000|d[89a-f][0-9a-f]{2})/g;

// A value Postgres would refuse is stored degraded: an outcome that can't be written makes the job run again.
function toJson(value) {
  return stringify(value).replace(PG_UNSAFE, match => (match === '\\\\' ? match : '\\ufffd'));
}

// JSON has no BigInt, so one is stored as a string.
function bigintAsString(key, value) {
  return typeof value === 'bigint' ? String(value) : value;
}

function stringify(value) {
  try {
    // undefined, a function and a symbol have no JSON: they are stored as null
    return JSON.stringify(value, bigintAsString) ?? 'null';
  } catch {
    return '"[Unserializable]"'; // a cycle, or a getter or toJSON that throws
  }
}

function createModel(db, schema) {
  const table = tableName(schema);

  async function query(text, params) {
    const { rows } = await db.query(text, params);
    return rows;
  }

  async function insert(jobs) {
    if (!jobs.length) return [];
    if (jobs.length > MAX_BATCH) throw new Error(`pg-throttle: a batch holds at most ${MAX_BATCH} jobs`);
    const params = [];
    const tuples = jobs.map((job, i) => {
      params.push(
        job.topic,
        job.scope ?? null,
        JSON.stringify(job.data ?? {}),
        job.priority ?? 0,
        job.startAfter ?? null,
        job.batchId ?? null,
      );
      const n = i * 6;
      return `($${n + 1}, $${n + 2}, $${n + 3}::jsonb, $${n + 4}, $${n + 5}, $${n + 6})`;
    });
    const rows = await query(
      `INSERT INTO ${table} (topic, scope, data, priority, start_after, batch_id)
       VALUES ${tuples.join(', ')}
       RETURNING id`,
      params,
    );
    return rows.map(row => String(row.id));
  }

  // SKIP LOCKED: a concurrent claim passes over these rows instead of waiting.
  // With a scopeDepth, only the first scopeDepth due rows of a scope count, so one busy scope can't fill the batch.
  async function claim(topic, batchSize, scopeDepth) {
    const rows = await query(
      `WITH picked AS (
         SELECT id FROM ${table} j
         WHERE topic = $1 AND ${DUE}
           AND ($3::int IS NULL OR scope IS NULL OR id IN (
                 SELECT id FROM ${table}
                 WHERE topic = j.topic AND scope = j.scope AND ${DUE}
                 ORDER BY priority DESC, created_at, id
                 LIMIT $3))
         ORDER BY priority DESC, created_at, id
         LIMIT $2
         FOR UPDATE SKIP LOCKED
       ), claimed AS (
         UPDATE ${table} j SET status = 'R', started_at = now()
         FROM picked
         WHERE j.id = picked.id AND j.status = 'P'
         RETURNING j.*
       )
       SELECT * FROM claimed ORDER BY priority DESC, created_at, id`,
      [topic, batchSize, scopeDepth],
    );
    return rows.map(toJob);
  }

  function release(ids) {
    return query(`UPDATE ${table} SET status = 'P', started_at = NULL WHERE id = ANY($1) AND status = 'R'`, [ids]);
  }

  // Tried twice: a hiccup must not cost a second run of a finished handler. The status = 'R' guard makes a
  // repeat harmless.
  async function finish(id, status, result) {
    const text = `UPDATE ${table} SET status = $2, result = $3::jsonb, completed_at = now()
                  WHERE id = $1 AND status = 'R'`;
    const params = [id, status, toJson(result)];
    try {
      await query(text, params);
    } catch {
      await query(text, params);
    }
  }

  // False once the retries are spent.
  async function retry(id, retryLimit, delayMs) {
    const rows = await query(
      `UPDATE ${table}
       SET status = 'P', retry_count = retry_count + 1, started_at = NULL,
           start_after = now() + $3 * interval '1 millisecond'
       WHERE id = $1 AND status = 'R' AND retry_count < $2
       RETURNING id`,
      [id, retryLimit, delayMs],
    );
    return rows.length > 0;
  }

  async function running(topic) {
    const rows = await query(`SELECT * FROM ${table} WHERE topic = $1 AND status = 'R'`, [topic]);
    return rows.map(toJob);
  }

  return { insert, claim, release, finish, retry, running };
}

module.exports = { setup, createModel };
