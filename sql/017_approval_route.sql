-- 017：审批按业务域路由
--
-- 现在的审批只记「谁批的」，不判断「谁该批」。结果：P0 数据库删除的审批，
-- 任何有权限的人都点得下去——包括根本不知道这个库是干什么的人。
--
-- 模型：
--   job_approval_rules.match     命中条件（host / keyword / job_name / method，全部给定时是 AND）
--   job_approval_rules.approvers 该域指定的审批人（["*"] = 不限，保持旧行为）
--   job_approvals.approver_group 建单时把命中的审批人**快照**下来 ——
--                                事后改规则不应该改写历史（复盘要看当时谁有资格批）
--
-- 优先级：priority 小的先匹配，命中即停（和告警路由同一套直觉）。

CREATE TABLE IF NOT EXISTS job_approval_rules (
    id            serial PRIMARY KEY,
    name          text NOT NULL UNIQUE,
    priority      int  NOT NULL DEFAULT 100,
    enabled       boolean NOT NULL DEFAULT true,
    match         jsonb NOT NULL DEFAULT '{}'::jsonb,
    approvers     jsonb NOT NULL DEFAULT '[]'::jsonb,
    min_approvals int  NOT NULL DEFAULT 0,   -- 0 = 不改变声明值；>0 = 至少这么多人
    note          text NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS approver_group jsonb NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS route_rule_id  int;
ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS route_name     text NOT NULL DEFAULT '';

-- 视图要带出审批人，否则页面看不见「该找谁批」。
-- CREATE OR REPLACE VIEW 不能加列，只能先删再建。
DROP VIEW IF EXISTS v_pending_approvals;
CREATE VIEW v_pending_approvals AS
SELECT a.id,
       a.job_id,
       j.name AS job_name,
       a.run_id,
       a.step_index,
       a.step_name,
       a.prompt,
       a.requested_at,
       a.expires_at,
       a.min_approvals,
       jsonb_array_length(a.votes) AS vote_count,
       a.votes,
       a.escalated_at,
       a.grace_until,
       a.grace_minutes,
       a.on_timeout,
       (a.escalated_at IS NOT NULL) AS is_escalated,
       a.approver_group,
       a.route_name,
       a.route_rule_id
  FROM job_approvals a
  JOIN jobs j ON j.id = a.job_id
 WHERE a.status = 'pending'
 ORDER BY a.requested_at;
