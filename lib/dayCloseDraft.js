async function completeBusinessDayDrafts(queryable, { branchId, businessDate, userId }) {
  const result = await queryable.query(`UPDATE controlling.cash_workflow_drafts
    SET status='completed',closed_at=NOW(),updated_at=NOW(),updated_by_user_id=$3,revision=revision+1
    WHERE filiale_id=$1 AND business_date=$2 AND status='active'`, [branchId, businessDate, userId]);
  return Number(result.rowCount || 0);
}

async function lockDraftBusinessDay(queryable, { branchId, businessDate }) {
  const result = await queryable.query(`SELECT status FROM core.cash_business_days
    WHERE branch_id=$1 AND business_date=$2
    FOR SHARE`, [branchId, businessDate]);
  return result.rows[0]?.status || null;
}

module.exports = { completeBusinessDayDrafts, lockDraftBusinessDay };
