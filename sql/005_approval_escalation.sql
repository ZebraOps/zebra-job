-- 005：审批超时分级（先升级提醒，再宽限，最后才中止）
--
-- 现在的行为是「到期即中止」：没人批 → 编排失败。问题是很多审批不是「不批」，
-- 而是「当事人不在电脑前」。直接判死既冤枉了流程，也丢了这次处置。
--
-- 分三阶段：
--   pending ──(timeout_minutes 到)──> escalated（发提醒，进入宽限，状态仍 pending）
--                                      └─(grace 到仍没人批)──> expired（中止执行）
-- 任一阶段有人投票，都按正常审批处理。

ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS escalated_at timestamptz;
ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS grace_until timestamptz;
ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS grace_minutes integer NOT NULL DEFAULT 15;
ALTER TABLE job_approvals ADD COLUMN IF NOT EXISTS on_timeout text NOT NULL DEFAULT 'escalate';

-- 视图只在这里定义一处（004 里的旧定义已删除，避免重放时列不匹配）
DROP VIEW IF EXISTS v_pending_approvals;
CREATE VIEW v_pending_approvals AS
SELECT a.id, a.job_id, j.name AS job_name, a.run_id, a.step_index, a.step_name,
       a.prompt, a.requested_at, a.expires_at, a.min_approvals,
       jsonb_array_length(a.votes) AS vote_count,
       a.votes,
       a.escalated_at, a.grace_until, a.grace_minutes, a.on_timeout,
       (a.escalated_at IS NOT NULL) AS is_escalated
FROM job_approvals a JOIN jobs j ON j.id = a.job_id
WHERE a.status = 'pending'
ORDER BY a.requested_at ASC;
