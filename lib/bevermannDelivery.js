'use strict';

const BEVERMANN_NEIGHBORS = new Map([
  ['Vreden', 'Ahaus'], ['Ahaus', 'Vreden'],
  ['Telgte', 'Münster'], ['Münster', 'Telgte'],
]);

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

module.exports = { BEVERMANN_NEIGHBORS, bevermannDeliveryTarget };
