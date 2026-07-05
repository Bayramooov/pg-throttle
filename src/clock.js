// A rate wait ends only on stop(), never on wake(), so waking can never let a job skip its limit.
function createClock() {
  let stopped = false;
  const waits = new Set();
  let napEnd = null; // the loop naps one at a time, so a single ender suffices
  let woken = false; // a wake that lands between naps (e.g. mid-claim) — consumed by the next nap so it isn't lost

  function sleep(ms, wakeable) {
    return new Promise((resolve) => {
      if (stopped) return resolve();
      const timer = setTimeout(end, ms);
      waits.add(end);
      if (wakeable) napEnd = end;
      function end() {
        clearTimeout(timer);
        waits.delete(end);
        if (wakeable) napEnd = null;
        resolve();
      }
    });
  }

  return {
    nap(ms) {
      if (!woken) return sleep(ms, true);
      woken = false;
      return Promise.resolve();
    },
    wait: (ms) => sleep(ms, false),
    wake() {
      if (napEnd) napEnd();
      else woken = true;
    },
    stop: () => { stopped = true; for (const end of [...waits]) end(); },
    reset: () => { stopped = false; woken = false; },
    get stopped() { return stopped; },
  };
}

// Per-waiter: the underlying work keeps running and co-waiters still settle.
function withTimeout(promise, timeoutMs, message = `pg-throttle: timed out after ${timeoutMs}ms`) {
  if (!timeoutMs) return promise;
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(message)), timeoutMs);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

module.exports = { createClock, withTimeout };
