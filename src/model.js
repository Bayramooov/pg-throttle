// The DDL below is mirrored in README.md ("Table") — keep them in sync.
const TABLE = 'throttle_jobs';

const DDL = `
  CREATE TABLE IF NOT EXISTS ${TABLE} (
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
    ON ${TABLE} (topic, priority DESC, created_at, id) WHERE status = 'P';
  CREATE INDEX IF NOT EXISTS ${TABLE}_scope_idx
    ON ${TABLE} (topic, scope, priority DESC, created_at, id) WHERE status = 'P';
  CREATE INDEX IF NOT EXISTS ${TABLE}_recover_idx
    ON ${TABLE} (topic) WHERE status = 'R';
`;

function setup(db) {
  return db.query(DDL);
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

async function insert(db, jobs) {
  if (!jobs.length) return [];
  const params = [];
  const tuples = jobs.map((j, i) => {
    const base = i * 6;
    params.push(j.topic, j.scope ?? null, JSON.stringify(j.data ?? {}), j.priority ?? 0, j.startAfter ?? null, j.batchId ?? null);
    return `($${base + 1}, $${base + 2}, $${base + 3}::jsonb, $${base + 4}, $${base + 5}, $${base + 6})`;
  });
  const { rows } = await db.query(
    `INSERT INTO ${TABLE} (topic, scope, data, priority, start_after, batch_id)
     VALUES ${tuples.join(', ')} RETURNING id`,
    params,
  );
  return rows.map(r => String(r.id));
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
      ),
      updated AS (
        UPDATE ${TABLE} j SET status = 'R', started_at = now()
        FROM picked WHERE j.id = picked.id AND j.status = 'P'
        RETURNING j.*
      )
      SELECT * FROM updated ORDER BY priority DESC, created_at, id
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
      ),
      updated AS (
        UPDATE ${TABLE} j SET status = 'R', started_at = now()
        FROM picked WHERE j.id = picked.id AND j.status = 'P'
        RETURNING j.*
      )
      SELECT * FROM updated ORDER BY priority DESC, created_at, id
    `;

  const params = partitioned ? [topic, batchSize, scopeDepth] : [topic, batchSize];
  const { rows } = await db.query(sql, params);
  return rows;
}

async function peek(db, id) {
  const { rows } = await db.query(`SELECT status, result, topic FROM ${TABLE} WHERE id = $1`, [id]);
  return rows[0] ?? null;
}

// A stringify throw in finalize would strand the row 'R'.
function toJson(value) {
  try {
    return JSON.stringify(value ?? null);
  } catch {
    const seen = new WeakSet();
    try {
      return JSON.stringify(value, (key, v) => {
        if (typeof v === 'bigint') return v.toString();
        if (typeof v === 'object' && v !== null) {
          if (seen.has(v)) return '[Circular]';
          seen.add(v);
        }
        return v;
      });
    } catch {
      return '"[Unserializable]"'; // a getter or toJSON can still throw
    }
  }
}

function complete(db, id, result) {
  return db.query(
    `UPDATE ${TABLE} SET status='C', result=$2::jsonb, completed_at=now()
     WHERE id=$1 AND status='R'`,
    [id, toJson(result)],
  );
}

function fail(db, id, summary) {
  return db.query(
    `UPDATE ${TABLE} SET status='F', result=$2::jsonb, completed_at=now()
     WHERE id=$1 AND status='R'`,
    [id, toJson(summary)],
  );
}

async function retry(db, id, retryLimit, delayMs) {
  const { rowCount } = await db.query(
    `UPDATE ${TABLE}
       SET status='P', retry_count=retry_count+1,
           start_after = now() + ($3 * interval '1 millisecond'),
           started_at = NULL
     WHERE id=$1 AND status='R' AND retry_count < $2`,
    [id, retryLimit, delayMs],
  );
  return rowCount > 0;
}

function recover(db, topic) {
  return db.query(
    `UPDATE ${TABLE} SET status='P', started_at=NULL
     WHERE topic=$1 AND status='R'`,
    [topic],
  );
}

module.exports = { setup, toJob, insert, claim, peek, complete, fail, retry, recover };
