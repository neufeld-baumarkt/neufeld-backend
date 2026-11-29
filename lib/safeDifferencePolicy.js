const { mayOverrideBankControl } = require('./cashControlPolicy');

function mayResolveSafeDifference(user, env = process.env) {
  if (!user || user.role === 'Filiale') return false;
  return mayOverrideBankControl(user)
    || ['PETER', 'ALEX', 'MIRKO'].some((name) => {
      const id = env[`CARD_PAYMENTS_BETA_${name}_ID`];
      return /^[1-9]\d*$/.test(id || '') && id === String(user.id);
    });
}

function resolutionValues(count, input) {
  const actual = input.actualCents ?? Number(count.counted_total_cents);
  const target = input.targetCents ?? (count.eurocontrol_total_cents == null ? null : Number(count.eurocontrol_total_cents));
  const reason = typeof input.reason === 'string' ? input.reason.trim() : '';
  if ((input.actualCents != null && input.physicalCountConfirmed !== true)
      || (input.actualCents == null && input.targetCents == null)
      || ![actual, target].every((value) => Number.isInteger(value) && value >= 0 && value <= 2147483647)
      || actual !== target || reason.length < 3 || reason.length > 500) {
    throw Object.assign(new Error('Bitte gleiche Ist- und Sollbeträge und eine Begründung für die Klärung erfassen.'), { statusCode: 400 });
  }
  return { actual, target, reason };
}

module.exports = { mayResolveSafeDifference, resolutionValues };
