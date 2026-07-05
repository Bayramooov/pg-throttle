// The DDL below is mirrored in README.md ("Schema") — keep them in sync.
const TABLE = 'throttle_jobs';

// ponytail: int4 `id` caps the table at ~2.1B lifetime rows; switch to bigserial (and Number()-cast
// in toJob/insert) if a queue will ever exceed that.
const SCHEMA_SQL = `
  CREATE TABLE IF NOT EXISTS ${TABLE} (
    id           serial      NOT NULL PRIMARY KEY,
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
    ON ${TABLE} (topic, scope, priority DESC, created_at, id) WHERE status = 'P';
  CREATE INDEX IF NOT EXISTS ${TABLE}_recover_idx
    ON ${TABLE} (topic) WHERE status = 'R';
`;

function migrate(db) {
  return db.query(SCHEMA_SQL);
}

function toJob(row) {
  return {
    id: row.id,
    topic: row.topic,
    scope: row.scope,
    data: row.data,
    priority: row.priority,
    retryCount: row.retry_count,
    startAfter: row.start_after,
    createdAt: row.created_at,
  };
}

async function insert(db, jobs) {
  if (!jobs.length) return [];
  const params = [];
  const tuples = jobs.map((j, i) => {
    const base = i * 6;
    params.push(j.topic ?? 'DEFAULT', j.scope ?? null, JSON.stringify(j.data ?? {}), j.priority ?? 0, j.startAfter ?? null, j.batchId ?? null);
    return `($${base + 1}, $${base + 2}, $${base + 3}::jsonb, $${base + 4}, $${base + 5}, $${base + 6})`;
  });
  const { rows } = await db.query(
    `INSERT INTO ${TABLE} (topic, scope, data, priority, start_after, batch_id)
     VALUES ${tuples.join(', ')} RETURNING id`,
    params,
  );
  return rows.map(r => r.id);
}

async function claim(db, { topic, batchSize, scopeDepth }) {
  const partitioned = Number.isFinite(scopeDepth); // finite scopeDepth ⇒ cap rows per scope

  const sql = partitioned
    ? `
      WITH ranked AS (
        SELECT id,
               ROW_NUMBER() OVER (PARTITION BY scope
                                  ORDER BY priority DESC, created_at, id) AS rn
        FROM ${TABLE}
        WHERE topic = $1
          AND status = 'P'
          AND (start_after IS NULL OR start_after <= now())
      ),
      picked AS (
        SELECT r.id FROM ranked r
        JOIN ${TABLE} j ON j.id = r.id
        WHERE j.scope IS NULL OR r.rn <= $3
        ORDER BY j.priority DESC, j.created_at, j.id
        LIMIT $2
        FOR UPDATE OF j SKIP LOCKED
      )
      UPDATE ${TABLE} j SET status = 'R', started_at = now()
      FROM picked WHERE j.id = picked.id AND j.status = 'P'
      RETURNING j.*
    `
    : `
      WITH picked AS (
        SELECT id FROM ${TABLE}
        WHERE topic = $1
          AND status = 'P'
          AND (start_after IS NULL OR start_after <= now())
        ORDER BY priority DESC, created_at, id
        LIMIT $2
        FOR UPDATE SKIP LOCKED
      )
      UPDATE ${TABLE} j SET status = 'R', started_at = now()
      FROM picked WHERE j.id = picked.id AND j.status = 'P'
      RETURNING j.*
    `;

  const params = partitioned ? [topic ?? 'DEFAULT', batchSize, scopeDepth] : [topic ?? 'DEFAULT', batchSize];
  const { rows } = await db.query(sql, params);
  return rows;
}

async function peek(db, id) {
  const { rows } = await db.query(`SELECT status, result, topic FROM ${TABLE} WHERE id = $1`, [id]);
  return rows[0] ?? null;
}

function complete(db, id, result) {
  return db.query(
    `UPDATE ${TABLE} SET status='C', result=$2::jsonb, completed_at=now()
     WHERE id=$1 AND status='R'`,
    [id, JSON.stringify(result ?? null)],
  );
}

function fail(db, id, summary) {
  return db.query(
    `UPDATE ${TABLE} SET status='F', result=$2::jsonb, completed_at=now()
     WHERE id=$1 AND status='R'`,
    [id, JSON.stringify(summary ?? null)],
  );
}

async function retry(db, id, retryLimit, retryDelayMs) {
  const { rowCount } = await db.query(
    `UPDATE ${TABLE}
       SET status='P', retry_count=retry_count+1,
           start_after = now() + ($3 * interval '1 millisecond'),
           started_at = NULL
     WHERE id=$1 AND status='R' AND retry_count < $2
     RETURNING id`,
    [id, retryLimit, retryDelayMs],
  );
  return rowCount > 0;
}

function recover(db, topic) {
  return db.query(
    `UPDATE ${TABLE} SET status='P', started_at=NULL
     WHERE topic=$1 AND status='R'`,
    [topic ?? 'DEFAULT'],
  );
}

module.exports = { migrate, toJob, insert, claim, peek, complete, fail, retry, recover };
