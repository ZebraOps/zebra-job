-- 004：多级 / 双人审批
-- 背景：单点批准对高危操作不够——一个人手滑或判断失误就会直接落地。
-- 做法：审批步骤声明 min_approvals，凑够 N 个**不同**审批人的同意票才放行；
--       任何一个人拒绝即否决（单否决权），避免「三人都同意才能拦下一个明显错误的操作」。

ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS min_approvals integer NOT NULL DEFAULT 1;
ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS votes jsonb NOT NULL DEFAULT '[]'::jsonb;

-- 视图补上票数与要求，页面直接显示「1/2 已批准」
DROP VIEW IF EXISTS v_pending_approvals;
CREATE VIEW v_pending_approvals AS
SELECT a.id, a.job_id, j.name AS job_name, a.run_id, a.step_index, a.step_name,
       a.prompt, a.requested_at, a.expires_at, a.min_approvals,
       jsonb_array_length(a.votes) AS vote_count,
       a.votes
FROM job_approvals a JOIN jobs j ON j.id = a.job_id
WHERE a.status = 'pending'
ORDER BY a.requested_at ASC;
