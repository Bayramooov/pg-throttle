function createDeferreds() {
  const pending = new Map();

  function awaitJob(id) {
    let entry = pending.get(id);
    if (!entry) {
      entry = {};
      entry.promise = new Promise((res, rej) => {
        entry.resolve = res;
        entry.reject = rej;
      });
      pending.set(id, entry);
    }
    return entry.promise;
  }

  function take(id) {
    const entry = pending.get(id);
    if (entry) pending.delete(id);
    return entry;
  }

  // No-op if unawaited or already settled, so settling any job id is safe.
  const resolve = (id, value) => take(id)?.resolve(value);
  const reject = (id, error) => take(id)?.reject(error);

  function rejectAll(err) {
    for (const entry of pending.values()) entry.reject(err);
    pending.clear();
  }

  return { awaitJob, resolve, reject, rejectAll };
}

module.exports = createDeferreds;
