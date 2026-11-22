-- 004：多级 / 双人审批
-- 背景：单点批准对高危操作不够——一个人手滑或判断失误就会直接落地。
-- 做法：审批步骤声明 min_approvals，凑够 N 个**不同**审批人的同意票才放行；
--       任何一个人拒绝即否决（单否决权），避免「三人都同意才能拦下一个明显错误的操作」。

ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS min_approvals integer NOT NULL DEFAULT 1;
ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS votes jsonb NOT NULL DEFAULT '[]'::jsonb;

-- 视图定义见 005_approval_escalation.sql（只保留一处定义，避免重放时列不匹配）
