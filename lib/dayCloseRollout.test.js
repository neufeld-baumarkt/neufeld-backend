const test = require('node:test');
const assert = require('node:assert/strict');
const { dayCloseRollout } = require('./dayCloseRollout');

const pilotConfig = { TAGESABSCHLUSS_PILOT_USER_ID: '101' };
const pilotUser = { id: 101, role: 'Admin', filiale: 'Alle' };

test('gives only the configured central account the personal preview for all four branches', () => {
  const branches = ['Telgte', 'Ahaus', 'Vreden', 'Münster'];
  assert.deepEqual(dayCloseRollout(pilotUser, pilotConfig), { selectableBranches: branches, wizardBranches: branches });
  assert.deepEqual(dayCloseRollout({ id: 102, role: 'Admin', filiale: 'Alle' }, pilotConfig), { selectableBranches: [], wizardBranches: [] });
  assert.deepEqual(dayCloseRollout({ id: 101, role: 'Filiale', filiale: 'Münster' }, pilotConfig), {
    selectableBranches: [], wizardBranches: [],
  });
  assert.deepEqual(dayCloseRollout(pilotUser, {}), { selectableBranches: [], wizardBranches: [] });
});

test('enables Münster separately while leaving other branches on the current workflow', () => {
  const env = { ...pilotConfig, TAGESABSCHLUSS_RELEASED_BRANCHES: ' Münster,Unbekannt ' };
  assert.deepEqual(dayCloseRollout({ id: 102, role: 'Filiale', filiale: 'Münster' }, env), {
    selectableBranches: [], wizardBranches: ['Münster'],
  });
  assert.deepEqual(dayCloseRollout({ id: 103, role: 'Filiale', filiale: 'Ahaus' }, env), {
    selectableBranches: [], wizardBranches: [],
  });
});
