-- 002：任务编排（顺序步骤）
-- 定位：ZebraJob 只负责「按顺序把步骤打出去，并在失败时中止」。
-- 人工审批节点不在这里实现：那是 ZebraAgent 的能力，接的时候作为一个 step 调它的审批接口。

ALTER TABLE jobs ADD COLUMN IF NOT EXISTS steps jsonb NOT NULL DEFAULT '[]'::jsonb;

CREATE OR REPLACE VIEW v_job_steps AS
SELECT j.id, j.name, j.enabled, jsonb_array_length(j.steps) AS step_count
FROM jobs j
WHERE jsonb_array_length(j.steps) > 0;
