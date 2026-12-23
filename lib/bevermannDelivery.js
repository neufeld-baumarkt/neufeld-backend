'use strict';

const BEVERMANN_NEIGHBORS = new Map([
  ['Vreden', 'Ahaus'], ['Ahaus', 'Vreden'],
  ['Telgte', 'Münster'], ['Münster', 'Telgte'],
]);

const BEVERMANN_MINIMUM_PALLETS = 10;
const BEVERMANN_LARGE_ORDER_PALLETS = 15;
const BEVERMANN_SECOND_STOP_CENTS = 2500;
const BEVERMANN_UNLOADING_CENTS = 19500;

function bevermannPriceGroup(positions) {
  const pallets = positions.reduce((sum, position) => {
    const quantity = Number(position?.menge_kartons);
    if (!Number.isSafeInteger(quantity) || quantity <= 0) throw new Error('Nur ganze positive Palettenmengen sind zulässig.');
    return sum + quantity;
  }, 0);
  if (!Number.isSafeInteger(pallets) || pallets < BEVERMANN_MINIMUM_PALLETS) {
    throw new Error(`Die Bestellung muss mindestens ${BEVERMANN_MINIMUM_PALLETS} Paletten enthalten.`);
  }
  return pallets >= BEVERMANN_LARGE_ORDER_PALLETS ? 15 : 10;
}

function bevermannArticleForPriceGroup(article, group) {
  const ek = group === 15 ? article.ek_cent : article.ek_10_cent;
  if (!Number.isSafeInteger(ek) || ek <= 0) return null;
  return { ...article, ek_cent: ek, ek_einzel: ek / 100, ek_pro_karton: ek * article.ve_stueck / 100 };
}

function addBevermannDeliveryCosts(plan, { secondStop, unloadingHelp }) {
  if (unloadingHelp !== undefined && typeof unloadingHelp !== 'boolean') throw new Error('Die Angabe zur Abladehilfe ist ungültig.');
  const fees = {
    secondStopCents: secondStop ? BEVERMANN_SECOND_STOP_CENTS : 0,
    unloadingHelpCents: unloadingHelp ? BEVERMANN_UNLOADING_CENTS : 0,
  };
  const feeCents = fees.secondStopCents + fees.unloadingHelpCents;
  const goodsCents = plan.totalCents;
  const totalCents = goodsCents + feeCents;
  if (totalCents > 999999999999) throw new Error('Bestellwert ist zu groß');
  const sourceNet = Math.round(plan.sourceNet * 100 + feeCents) / 100;
  const snapshot = plan.splitSnapshot;
  if (snapshot.mode === 'split') {
    snapshot.gesamtbetrag = totalCents / 100;
    snapshot.rest.betrag = sourceNet;
  } else snapshot.betrag = totalCents / 100;
  return { ...plan, totalCents, totalNet: totalCents / 100, sourceNet, fees, goodsCents };
}

function bevermannDeliveryTarget(plan, mode) {
  const targets = plan.budgetSplits.map(({ filiale }) => filiale);
  if (targets.length === 0 && mode === 'single') return null;
  if (targets.length > 0 && mode === 'internal') return null;
  if (targets.length === 0 || mode !== 'both') throw new Error('Bevermann-Lieferart ist ungültig');

  const [target] = targets;
  if (targets.length !== 1 || target !== BEVERMANN_NEIGHBORS.get(plan.sourceFiliale)) {
    throw new Error('Zwei Lieferadressen sind nur für Vreden/Ahaus oder Telgte/Münster möglich.');
  }
  let sourcePallets = 0;
  let targetPallets = 0;
  for (const { articleId, totalPieces, veSize } of plan.positions) {
    const targetPieces = plan.splitSnapshot.artikel[articleId]?.zeilen[0]?.menge_stueck ?? 0;
    targetPallets += Math.floor(targetPieces / veSize);
    sourcePallets += Math.floor((totalPieces - targetPieces) / veSize);
  }
  const tooSmall = [
    [plan.sourceFiliale, sourcePallets], [target, targetPallets],
  ].filter(([, pallets]) => pallets < 6).map(([filiale, pallets]) => `${filiale} (${pallets} volle Paletten)`);
  if (tooSmall.length) {
    throw new Error(`Lieferung für ${tooSmall.join(' und ')} zu klein. Bitte Rücksprache mit Mirko oder Alex halten.`);
  }
  return target;
}

module.exports = {
  BEVERMANN_NEIGHBORS, BEVERMANN_MINIMUM_PALLETS, BEVERMANN_LARGE_ORDER_PALLETS,
  BEVERMANN_SECOND_STOP_CENTS, BEVERMANN_UNLOADING_CENTS,
  bevermannPriceGroup, bevermannArticleForPriceGroup, addBevermannDeliveryCosts, bevermannDeliveryTarget,
};
