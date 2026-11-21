-- 003：编排中的人工审批节点
-- 为什么放在调度器里只做「挂起/恢复」，不做审批规则：
--   规则（谁能批、几级审批）属于 ZebraAgent 的审批域；这里只保证
--   「执行到敏感步骤必须停下来，等一个明确的人为决定」。

CREATE TABLE IF NOT EXISTS job_approvals (
    id            bigserial PRIMARY KEY,
    job_id        bigint NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    run_id        bigint NOT NULL REFERENCES job_runs(id) ON DELETE CASCADE,
    step_index    integer NOT NULL,
    step_name     text NOT NULL DEFAULT '',
    prompt        text NOT NULL DEFAULT '',
    status        text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected', 'expired')),
    requested_at  timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL,
    decided_at    timestamptz,
    decided_by    text NOT NULL DEFAULT '',
    reason        text NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_approvals_pending ON job_approvals (status, expires_at);

-- 挂起中的执行不能再被当成「仍在跑」占并发槽；给它独立状态
DO $$
BEGIN
    ALTER TABLE job_runs DROP CONSTRAINT IF EXISTS job_runs_status_check;
    ALTER TABLE job_runs ADD CONSTRAINT job_runs_status_check
        CHECK (status IN ('running', 'success', 'failed', 'timeout', 'skipped', 'blocked'));
END $$;

CREATE OR REPLACE VIEW v_pending_approvals AS
SELECT a.id, a.job_id, j.name AS job_name, a.run_id, a.step_index, a.step_name,
       a.prompt, a.requested_at, a.expires_at
FROM job_approvals a JOIN jobs j ON j.id = a.job_id
WHERE a.status = 'pending'
ORDER BY a.requested_at ASC;
