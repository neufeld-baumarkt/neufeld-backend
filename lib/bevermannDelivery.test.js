'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { calculateOrderPlan } = require('./orderRules');
const { bevermannDeliveryTarget } = require('./bevermannDelivery');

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
