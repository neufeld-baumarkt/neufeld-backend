'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { calculateOrderPlan } = require('./orderRules');
const { bevermannDeliveryTarget, bevermannPriceGroup, bevermannArticleForPriceGroup, addBevermannDeliveryCosts } = require('./bevermannDelivery');

function plan(target, quantity, unit = 'karton') {
  return calculateOrderPlan({
    sourceFiliale: 'Vreden',
    validBranches: ['Vreden', 'Ahaus', 'Telgte'],
    minimumOrderVe: 15,
    articles: [{ id: 'TEST', supplier_article_no: 'TEST', kunden_art_nr: 'TEST', ve_stueck: 5, ek_pro_karton: 6.15 }],
    requestedPositions: [{ articleId: 'TEST', menge_kartons: 15 }],
    splitDetails: target ? { TEST: { zeilen: [{ target_filiale: target, einheit: unit, menge: quantity }] } } : {},
  });
}

test('one pallet goes to the target budget even when only the source is supplied', () => {
  const order = plan('Ahaus', 1);
  assert.equal(bevermannDeliveryTarget(order, 'internal'), null);
  assert.deepEqual(order.budgetSplits, [{ filiale: 'Ahaus', betrag: 6.15 }]);
  assert.equal(order.sourceNet, 86.10);
  assert.throws(() => bevermannDeliveryTarget(order, 'both'), /Ahaus.*Mirko oder Alex/);
});

test('shipment choice changes delivery addresses while preserving cent-exact allocation', () => {
  const order = plan('Ahaus', 31, 'stueck');
  assert.equal(bevermannDeliveryTarget(order, 'both'), 'Ahaus');
  assert.equal(bevermannDeliveryTarget(order, 'internal'), null);
  assert.deepEqual(order.budgetSplits, [{ filiale: 'Ahaus', betrag: 38.13 }]);
  assert.equal(order.sourceNet, 54.12);
  assert.throws(() => bevermannDeliveryTarget(plan('Telgte', 6), 'both'), /Vreden\/Ahaus/);
  assert.throws(() => bevermannDeliveryTarget(order, 'single'), /Lieferart/);
});

test('single deliveries leave the full net cost with the ordering branch', () => {
  const order = plan();
  assert.equal(bevermannDeliveryTarget(order, 'single'), null);
  assert.deepEqual(order.budgetSplits, []);
  assert.equal(order.sourceNet, 92.25);
});

test('Preisstaffel zählt alle bestellten Paletten und sperrt Bestellungen unter zehn', () => {
  const rows = (...quantities) => quantities.map((menge_kartons) => ({ menge_kartons }));
  assert.throws(() => bevermannPriceGroup(rows(4, 5)), /mindestens 10/);
  for (const pallets of [10, 14]) assert.equal(bevermannPriceGroup(rows(5, pallets - 5)), 10);
  assert.equal(bevermannPriceGroup(rows(7, 8)), 15);
  assert.equal(bevermannPriceGroup(rows(20)), 15);
  const article = { ek_cent: 123, ek_10_cent: 149, ve_stueck: 5 };
  assert.equal(bevermannArticleForPriceGroup(article, 10).ek_pro_karton, 7.45);
  assert.equal(bevermannArticleForPriceGroup(article, 15).ek_pro_karton, 6.15);
  assert.equal(bevermannArticleForPriceGroup({ ...article, ek_10_cent: null }, 10), null);
});

test('Abladestelle und Abladehilfe belasten bei zwei Lieferadressen nur die Bestellfiliale', () => {
  const order = plan('Ahaus', 31, 'stueck');
  const priced = addBevermannDeliveryCosts(order, { secondStop: true, unloadingHelp: true });
  assert.deepEqual(priced.fees, { secondStopCents: 2500, unloadingHelpCents: 19500 });
  assert.equal(priced.goodsCents, 9225);
  assert.equal(priced.totalNet, 312.25);
  assert.equal(priced.sourceNet, 274.12);
  assert.deepEqual(priced.budgetSplits, [{ filiale: 'Ahaus', betrag: 38.13 }]);
  assert.equal(priced.splitSnapshot.rest.betrag, 274.12);
  assert.equal(priced.splitSnapshot.gesamtbetrag, 312.25);
  const single = addBevermannDeliveryCosts(plan(), { secondStop: false, unloadingHelp: true });
  assert.equal(single.totalNet, 287.25);
  assert.equal(single.splitSnapshot.betrag, 287.25);
  assert.throws(() => addBevermannDeliveryCosts(plan(), { unloadingHelp: 'true' }), /ungültig/);
});
