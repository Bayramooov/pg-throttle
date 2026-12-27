const SWEEP_EVERY = 10_000; // reserves

function toArray(rate) {
  if (rate == null) return [];
  return Array.isArray(rate) ? rate : [rate];
}

function createLimiter({ topicRate, scopeRate }, now = () => performance.now()) {
  // Each window keeps, per key, the start times still inside it, oldest first.
  const windows = [
    ...toArray(topicRate).map(w => ({ ...w, dim: 'topic', records: new Map() })),
    ...toArray(scopeRate).map(w => ({ ...w, dim: 'scope', records: new Map() })),
  ];

  // How many jobs of one scope may start at once: the smallest scope max. null without a scopeRate.
  const scopeMaxes = toArray(scopeRate).map(w => w.max);
  const scopeDepth = scopeMaxes.length ? Math.min(...scopeMaxes) : null;

  // A job without a scope skips the scope windows.
  function windowsOf(job) {
    const pairs = [];
    for (const w of windows) {
      const key = w.dim === 'topic' ? job.topic : job.scope;
      if (key != null) pairs.push([w, key]);
    }
    return pairs;
  }

  function waitNeeded(w, key, t) {
    const times = w.records.get(key);
    if (!times) return 0;
    let expired = 0;
    while (expired < times.length && times[expired] <= t - w.windowMs) expired++;
    times.splice(0, expired); // one cut: a shift() per entry is quadratic in a window of many thousands
    if (times.length === 0) {
      w.records.delete(key);
      return 0;
    }
    if (times.length < w.max) return 0;
    return times[0] + w.windowMs - t;
  }

  // waitNeeded only cleans the keys it is asked about. Without this, scopes seen once would stay forever.
  function sweep(t) {
    for (const w of windows) {
      for (const [key, times] of w.records) {
        const newest = times[times.length - 1];
        if (newest <= t - w.windowMs) w.records.delete(key);
      }
    }
  }

  let reserves = 0;

  // All or nothing: records the start in every window and returns 0, or records nothing and returns the wait.
  // Nothing is awaited in between, so two callers can't both take the last place.
  function reserve(job) {
    const t = now();
    reserves += 1;
    if (reserves >= SWEEP_EVERY) {
      reserves = 0;
      sweep(t);
    }

    const pairs = windowsOf(job);
    let waitMs = 0;
    for (const [w, key] of pairs) {
      waitMs = Math.max(waitMs, waitNeeded(w, key, t));
    }
    if (waitMs > 0) return waitMs;

    for (const [w, key] of pairs) {
      const times = w.records.get(key);
      if (times) times.push(t);
      else w.records.set(key, [t]);
    }
    return 0;
  }

  return { reserve, scopeDepth };
}

module.exports = createLimiter;
