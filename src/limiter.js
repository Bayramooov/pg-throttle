function toArray(rate) {
  if (rate == null) return [];
  return Array.isArray(rate) ? rate : [rate];
}

function createLimiter({ topicRate, scopeRate } = {}, now = () => performance.now()) {
  // An idle scope's entry lingers until it's next reserved and found empty — fine for one instance.
  const windows = [
    ...toArray(topicRate).map(w => ({ dim: 'topic', ...w, keys: new Map() })),
    ...toArray(scopeRate).map(w => ({ dim: 'scope', ...w, keys: new Map() })),
  ];

  const scopeMaxes = toArray(scopeRate).map(w => w.max);
  const scopeDepth = scopeMaxes.length ? Math.min(...scopeMaxes) : Infinity;

  function keyOf(w, job) {
    if (w.dim === 'topic') return job.topic;
    return job.scope ?? null;
  }

  function waitNeeded(w, key, t) {
    const times = w.keys.get(key);
    if (!times) return 0;
    while (times.length && times[0] <= t - w.windowMs) times.shift();
    if (times.length === 0) {
      w.keys.delete(key);
      return 0;
    }
    return times.length < w.max ? 0 : times[0] + w.windowMs - t;
  }

  function record(w, key, t) {
    const times = w.keys.get(key);
    if (times) times.push(t);
    else w.keys.set(key, [t]);
  }

  // No await between the check and the record, so concurrent callers can't over-admit.
  function reserve(job) {
    const t = now();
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
