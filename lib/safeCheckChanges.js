const { EventEmitter } = require('node:events');
const { berlinBusinessDate } = require('./cashBusinessDatePolicy');

const safeCheckChanges = new EventEmitter().setMaxListeners(0);

function notifySafeCheckChanged(branch, businessDate) {
  if (businessDate === berlinBusinessDate()) safeCheckChanges.emit(branch);
}

module.exports = { safeCheckChanges, notifySafeCheckChanged };
