// setTimeout turns a longer delay into 1 ms, so delays are cut to this. Ending a sleep early is safe:
// the loop just polls again, and a rate wait asks the limiter again.
const MAX_TIMER_MS = 2 ** 31 - 1;

function createClock() {
  let stopped = false;
  const cancels = new Set();
  let napEnd = null; // the loop naps one at a time, so one is enough
  let woken = false; // a wake that came while nobody napped: the next nap ends at once

  function sleep(ms, wakeable) {
    return new Promise(resolve => {
      if (stopped) return resolve();
      const timer = setTimeout(end, Math.min(ms, MAX_TIMER_MS));
      cancels.add(end);
      if (wakeable) napEnd = end;
      function end() {
        clearTimeout(timer);
        cancels.delete(end);
        if (wakeable) napEnd = null;
        resolve();
      }
    });
  }

  return {
    nap(ms) {
      if (woken) {
        woken = false;
        return Promise.resolve();
      }
      return sleep(ms, true);
    },
    // wake() must not end a rate wait, or waking could let a job skip its limit.
    wait(ms) {
      return sleep(ms, false);
    },
    wake() {
      if (napEnd) napEnd();
      else woken = true;
    },
    stop() {
      stopped = true;
      for (const cancel of [...cancels]) cancel();
    },
    reset() {
      stopped = false;
      woken = false;
    },
    get stopped() {
      return stopped;
    },
  };
}

// The promise is not cancelled: it goes on, and what it does later is ignored.
function withTimeout(promise, timeoutMs, message) {
  if (!timeoutMs) return promise;
  let timer;
  const timeout = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new Error(message)), Math.min(timeoutMs, MAX_TIMER_MS));
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

module.exports = { createClock, withTimeout };
