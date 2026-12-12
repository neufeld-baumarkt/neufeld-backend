const { BRANCH_ORDER } = require('./branchOrder');
const { canUseCashModule, isCentralRole } = require('./cashModuleAccess');

function dayCloseRollout(user, env = process.env) {
  const branch = String(user?.filiale || '').trim();
  const globalScope = isCentralRole(user?.role) && branch.toLocaleLowerCase('de-DE') === 'alle';
  const pilotId = env.TAGESABSCHLUSS_PILOT_USER_ID?.trim();
  const personalPilot = globalScope && /^[1-9]\d*$/.test(pilotId || '') && String(user.id) === pilotId;
  const released = new Set((env.TAGESABSCHLUSS_RELEASED_BRANCHES || '').split(',').map(name => name.trim()));
  const authorized = BRANCH_ORDER.filter(name => globalScope || name === branch && canUseCashModule(user));
  return {
    selectableBranches: personalPilot ? authorized : [],
    wizardBranches: authorized.filter(name => personalPilot || released.has(name)),
  };
}

module.exports = { dayCloseRollout };
