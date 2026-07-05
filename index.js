const createWorker = require('./src/worker');
const { migrate } = require('./src/model');

module.exports = { createWorker, migrate };
