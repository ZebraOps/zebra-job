-- ZebraJob 初始 schema（P0 薄调度内核）
-- 设计要点：
--   1. 只做「到点触发」，业务逻辑留在各服务（http / internal 两种 target）
--   2. 执行历史必须落库：没有历史，调度就等于黑盒
--   3. 选主靠 job_locks 行锁（不是「应该只有一个实例」）

CREATE TABLE IF NOT EXISTS jobs (
    id                bigserial PRIMARY KEY,
    name              text NOT NULL UNIQUE,
    kind              text NOT NULL CHECK (kind IN ('cron', 'interval', 'once')),
    cron              text NOT NULL DEFAULT '',          -- 5 段：分 时 日 月 周
    interval_s        integer NOT NULL DEFAULT 60 CHECK (interval_s >= 1),
    timezone          text NOT NULL DEFAULT 'Asia/Shanghai',  -- cron 只在指定时区解释
    target_type       text NOT NULL DEFAULT 'http' CHECK (target_type IN ('http', 'internal')),
    target            text NOT NULL,                     -- http: URL；internal: 函数名
    method            text NOT NULL DEFAULT 'POST',
    headers           jsonb NOT NULL DEFAULT '{}'::jsonb,
    body              jsonb NOT NULL DEFAULT '{}'::jsonb,
    timeout_s         integer NOT NULL DEFAULT 60 CHECK (timeout_s >= 1),
    max_retries       integer NOT NULL DEFAULT 0 CHECK (max_retries >= 0),
    retry_backoff_s   integer NOT NULL DEFAULT 30,
    -- 上一轮没跑完，这一轮到点了怎么办
    concurrency       text NOT NULL DEFAULT 'forbid' CHECK (concurrency IN ('allow', 'forbid', 'replace')),
    -- 错过执行（重启/选主切换）：skip=跳过并记 skipped，run_once=补一次，catch_up=按原计划补
    misfire_policy    text NOT NULL DEFAULT 'skip' CHECK (misfire_policy IN ('skip', 'run_once', 'catch_up')),
    severity          text NOT NULL DEFAULT 'P1' CHECK (severity IN ('P0', 'P1', 'P2')),
    notify_alert      boolean NOT NULL DEFAULT true,      -- 失败后灌进 ZebraAlert
    enabled           boolean NOT NULL DEFAULT true,
    owner             text NOT NULL DEFAULT 'platform',
    tenant_id         text NOT NULL DEFAULT 'default',    -- 多租户占位，先不启用
    -- 运行态
    next_run_at       timestamptz,
    last_run_at       timestamptz,
    last_status       text NOT NULL DEFAULT 'unknown',
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_jobs_due ON jobs (enabled, next_run_at) WHERE enabled;

CREATE TABLE IF NOT EXISTS job_runs (
    id           bigserial PRIMARY KEY,
    job_id       bigint NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    instance_id  text NOT NULL DEFAULT '',           -- 哪个实例执行的（多副本排查必用）
    scheduled_at timestamptz,
    started_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz,
    status       text NOT NULL CHECK (status IN ('running', 'success', 'failed', 'timeout', 'skipped', 'blocked')),
    attempt      integer NOT NULL DEFAULT 1,
    duration_ms  integer,
    status_code  integer,
    output       text NOT NULL DEFAULT '',
    error        text NOT NULL DEFAULT '',
    detail       jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS idx_runs_job ON job_runs (job_id, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_status ON job_runs (status, started_at DESC);

-- 选主 + 防重入
CREATE TABLE IF NOT EXISTS job_locks (
    name       text PRIMARY KEY,
    holder     text NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);

CREATE OR REPLACE VIEW v_job_health AS
SELECT j.id, j.name, j.kind, j.enabled, j.last_status, j.last_run_at, j.next_run_at,
       (SELECT count(*) FROM job_runs r WHERE r.job_id = j.id AND r.status = 'failed'
          AND r.started_at > now() - interval '24 hours') AS failed_24h,
       (SELECT count(*) FROM job_runs r WHERE r.job_id = j.id AND r.status = 'success'
          AND r.started_at > now() - interval '24 hours') AS ok_24h
FROM jobs j;
