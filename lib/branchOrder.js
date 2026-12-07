const BRANCH_ORDER = Object.freeze(['Telgte', 'Ahaus', 'Vreden', 'Münster']);

// column is an internal SQL identifier or expression supplied by the caller.
function branchOrderSql(column) {
  const ranks = BRANCH_ORDER.map((branch, index) => `WHEN '${branch}' THEN ${index + 1}`).join(' ');
  return `CASE ${column} ${ranks} ELSE ${BRANCH_ORDER.length + 1} END, ${column}`;
}

module.exports = { BRANCH_ORDER, branchOrderSql };
