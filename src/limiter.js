function toArray(rate) {
  if (rate == null) return [];
  return Array.isArray(rate) ? rate : [rate];
}

function createLimiter({ topicRate, scopeRate } = {}, now = () => performance.now()) {
  const windows = [
    ...toArray(topicRate).map(w => ({ dim: 'topic', ...w, records: new Map() })), //
    ...toArray(scopeRate).map(w => ({ dim: 'scope', ...w, records: new Map() })),
  ];

  const scopeMaxes = toArray(scopeRate).map(w => w.max);
  const scopeDepth = scopeMaxes.length ? Math.min(...scopeMaxes) : Infinity;

  function keyOf(w, job) {
    if (w.dim === 'topic') return job.topic;
    return job.scope;
  }

  function waitNeeded(w, key, t) {
    const times = w.records.get(key);
    if (!times) return 0;
    while (times.length && times[0] <= t - w.windowMs) times.shift();
    if (times.length === 0) {
      w.records.delete(key);
      return 0;
    }
    return times.length < w.max ? 0 : times[0] + w.windowMs - t;
  }

  function record(w, key, t) {
    const times = w.records.get(key);
    if (times) times.push(t);
    else w.records.set(key, [t]);
  }

  let reserves = 0;

  // waitNeeded only prunes keys it revisits — one-shot scopes would pile up forever.
  function sweep(t) {
    for (const w of windows) {
      for (const [key, times] of w.records) {
        if (times[times.length - 1] <= t - w.windowMs) w.records.delete(key);
      }
    }
  }

  // No await between the check and the record, so concurrent callers can't over-admit.
  function reserve(job) {
    const t = now();
    if (++reserves >= 10_000) {
      reserves = 0;
      sweep(t);
    }
    const active = [];
    for (const w of windows) {
      const key = keyOf(w, job);
      if (key != null) active.push([w, key]);
    }
    let waitMs = 0;
    for (const [w, key] of active) waitMs = Math.max(waitMs, waitNeeded(w, key, t));
    if (waitMs > 0) return waitMs; // all-or-nothing: record nothing unless every window has room
    for (const [w, key] of active) record(w, key, t);
    return 0;
  }

  return { reserve, scopeDepth };
}

module.exports = createLimiter;
