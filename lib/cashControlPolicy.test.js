const test = require('node:test');
const assert = require('node:assert/strict');
const { blindDepositDays, bankReleaseDetails, independentRecountDetails } = require('./cashControlPolicy');

const branchUser = { role:'Filiale', name:'Testfiliale' };
const peter = { role:'Admin', name:'Peter Neufeld' };
const alex = { role:'Geschäftsführer', name:'Alex Neufeld' };
const day = { access:false, bookedCents:15_000 };
const banknoteCounts = { 5000:3 };

test('prüft ausschließlich die gezählte Stückelung des SafeBags', () => {
  const saved = bankReleaseDetails(day,{ banknoteCounts },branchUser);
  assert.equal(saved.method,'physical_count');
  assert.equal(saved.countedBankCents,15_000);
  assert.throws(() => bankReleaseDetails(day,{ banknoteCounts:{5000:2} },branchUser),/gebuchten BaB/);
});

test('Einzahlungen ohne Kontrolle erfordern eine ausdrückliche Bestätigung je Geschäftstag', () => {
  assert.throws(() => blindDepositDays(['a','b'], ['a']), { statusCode:409 });
  assert.deepEqual(blindDepositDays(['a','b'], ['a','b','already-checked']), ['a','b']);
  assert.deepEqual(blindDepositDays([], ['a']), []);
});

test('eine bestätigte Abendzählung erlaubt die Freigabe und fehlende Altnachweise verlangen eine Kontrolle', () => {
  assert.equal(bankReleaseDetails({...day,access:true},{},branchUser).method,'evening_count');
  assert.throws(() => bankReleaseDetails({...day,access:null},{},branchUser),/Stückelung fehlt/);
});

test('nur Peter und Alex dürfen mit protokollierter Begründung aufheben', () => {
  const input = { override:true, reason:'Berechtigte technische Ausnahme' };
  assert.equal(bankReleaseDetails(day,input,peter).reason,input.reason);
  assert.equal(bankReleaseDetails(day,input,alex).method,'override');
  for (const user of [branchUser,{...branchUser,name:'Peter Neufeld'},{role:'Admin',name:'Testadmin'}]) {
    assert.throws(() => bankReleaseDetails(day,input,user),{ statusCode:403 });
  }
  assert.throws(() => bankReleaseDetails(day,{override:true},peter),/begründe/);
});

test('die separate Nachzählung addiert SafeBags und berechnet den Tresor aus der Stückelung', () => {
  const safe = { looseMoneyCents:100, rollCounts:{ 200:1 },noteCounts:{5000:1},countedTotalCents:1 };
  const settings = { fixed_drawer_cents:50_000,little_bertha_cents:100 };
  const details = independentRecountDetails({ safe,bags:[{label:'SB 1',countedCents:900}] },settings);
  assert.equal(details.safe.countedTotalCents,60_200);
  assert.equal(details.totalCents,61_100);
  assert.throws(() => independentRecountDetails({safe,bags:[{label:'SB',countedCents:1},{label:'sb',countedCents:2}]},settings),/nur einmal/);
});
