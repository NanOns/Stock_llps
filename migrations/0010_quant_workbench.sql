-- Phase 6 量化研究工作台前向迁移：自定义因子定义、实战策略方案库与异步研究任务存档。
-- 仅增补三张新表，不修改任何既有迁移或 Parquet 数据湖契约。

CREATE TABLE stock.custom_factor_defs (
    factor_id TEXT PRIMARY KEY,
    name_cn TEXT NOT NULL,
    group_cn TEXT NOT NULL DEFAULT '自定义因子',
    description_cn TEXT NOT NULL DEFAULT '',
    def_kind TEXT NOT NULL,
    formula_expr TEXT,
    composite_spec_json JSONB,
    direction SMALLINT NOT NULL DEFAULT 1,
    minimum_decision_at TEXT NOT NULL,
    warmup_sessions INTEGER NOT NULL DEFAULT 0,
    required_fields_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    formula_hash TEXT NOT NULL,
    is_archived BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_custom_factor_id_prefix CHECK (factor_id ~ '^custom_[a-z][a-z0-9_]{1,60}$'),
    CONSTRAINT ck_custom_factor_name_nonempty CHECK (BTRIM(name_cn) <> ''),
    CONSTRAINT ck_custom_factor_def_kind CHECK (def_kind IN ('EXPRESSION', 'COMPOSITE')),
    CONSTRAINT ck_custom_factor_payload CHECK (
        (def_kind = 'EXPRESSION' AND formula_expr IS NOT NULL AND BTRIM(formula_expr) <> '')
        OR (def_kind = 'COMPOSITE' AND composite_spec_json IS NOT NULL)
    ),
    CONSTRAINT ck_custom_factor_direction CHECK (direction IN (-1, 1)),
    CONSTRAINT ck_custom_factor_decision_at CHECK (minimum_decision_at IN ('EOD_1720', 'EVENING_2110', 'NEXT_OPEN_0905')),
    CONSTRAINT ck_custom_factor_warmup CHECK (warmup_sessions >= 0 AND warmup_sessions <= 500),
    CONSTRAINT ck_custom_factor_hash CHECK (formula_hash ~ '^[a-f0-9]{64}$')
);

CREATE TABLE stock.strategy_configs (
    strategy_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    category_tag TEXT NOT NULL DEFAULT '实战选股',
    decision_at TEXT NOT NULL,
    config_json JSONB NOT NULL,
    config_hash TEXT NOT NULL,
    is_starred BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_strategy_name_nonempty CHECK (BTRIM(name) <> ''),
    CONSTRAINT ck_strategy_decision_at CHECK (decision_at IN ('EOD_1720', 'EVENING_2110', 'NEXT_OPEN_0905')),
    CONSTRAINT ck_strategy_config_object CHECK (jsonb_typeof(config_json) = 'object'),
    CONSTRAINT ck_strategy_hash CHECK (config_hash ~ '^[a-f0-9]{64}$')
);

CREATE TABLE stock.research_async_jobs (
    job_id UUID PRIMARY KEY,
    job_type TEXT NOT NULL,
    title TEXT NOT NULL,
    strategy_id BIGINT,
    factor_id TEXT,
    snapshot_seq BIGINT,
    schema_contract_version TEXT,
    decision_at TEXT,
    start_date DATE,
    end_date DATE,
    as_of_date DATE,
    request_json JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'QUEUED',
    progress_pct SMALLINT NOT NULL DEFAULT 0,
    stage_label TEXT NOT NULL DEFAULT '排队等待执行',
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    summary_json JSONB,
    result_json JSONB,
    error_code TEXT,
    error_message TEXT,
    is_starred BOOLEAN NOT NULL DEFAULT FALSE,
    note TEXT NOT NULL DEFAULT '',
    elapsed_ms INTEGER,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    CONSTRAINT fk_research_jobs_strategy FOREIGN KEY (strategy_id) REFERENCES stock.strategy_configs(strategy_id) ON DELETE SET NULL,
    CONSTRAINT ck_research_jobs_type CHECK (job_type IN ('FACTOR_ANALYSIS', 'STRATEGY_BACKTEST', 'FACTOR_CORRELATION', 'PORTFOLIO_SIM', 'SIGNAL_STATS')),
    CONSTRAINT ck_research_jobs_title_nonempty CHECK (BTRIM(title) <> ''),
    CONSTRAINT ck_research_jobs_decision_at CHECK (decision_at IS NULL OR decision_at IN ('EOD_1720', 'EVENING_2110', 'NEXT_OPEN_0905')),
    CONSTRAINT ck_research_jobs_dates CHECK (
        (start_date IS NULL OR end_date IS NULL OR start_date <= end_date)
        AND (end_date IS NULL OR as_of_date IS NULL OR end_date <= as_of_date)
    ),
    CONSTRAINT ck_research_jobs_request_object CHECK (jsonb_typeof(request_json) = 'object'),
    CONSTRAINT ck_research_jobs_status CHECK (status IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'INTERRUPTED')),
    CONSTRAINT ck_research_jobs_progress CHECK (progress_pct BETWEEN 0 AND 100),
    CONSTRAINT ck_research_jobs_elapsed CHECK (elapsed_ms IS NULL OR elapsed_ms >= 0)
);

CREATE INDEX idx_custom_factor_defs_active
    ON stock.custom_factor_defs (is_archived, updated_at DESC);
CREATE INDEX idx_strategy_configs_updated
    ON stock.strategy_configs (is_starred DESC, updated_at DESC);
CREATE INDEX idx_research_jobs_list
    ON stock.research_async_jobs (created_at DESC, job_type, status);
CREATE INDEX idx_research_jobs_strategy
    ON stock.research_async_jobs (strategy_id, created_at DESC)
    WHERE strategy_id IS NOT NULL;
CREATE INDEX idx_research_jobs_factor
    ON stock.research_async_jobs (factor_id, created_at DESC)
    WHERE factor_id IS NOT NULL;

-- ---------- 表、列、约束与索引 100% 原生中文注释 ----------
COMMENT ON TABLE stock.custom_factor_defs IS '用户自定义公式因子与可视化多因子合成定义表，主键强制 custom_ 前缀避免与内置因子碰撞。';
COMMENT ON COLUMN stock.custom_factor_defs.factor_id IS '自定义因子稳定唯一标识，必须以 custom_ 开头。';
COMMENT ON COLUMN stock.custom_factor_defs.name_cn IS '自定义因子中文展示名称。';
COMMENT ON COLUMN stock.custom_factor_defs.group_cn IS '因子维度分组名称，默认自定义因子。';
COMMENT ON COLUMN stock.custom_factor_defs.description_cn IS '因子经济含义与策略用途说明。';
COMMENT ON COLUMN stock.custom_factor_defs.def_kind IS '定义类型：EXPRESSION（安全公式）或 COMPOSITE（多因子合成）。';
COMMENT ON COLUMN stock.custom_factor_defs.formula_expr IS 'EXPRESSION 类型的安全 DSL 公式文本，COMPOSITE 类型可为空。';
COMMENT ON COLUMN stock.custom_factor_defs.composite_spec_json IS 'COMPOSITE 类型的子因子权重、标准化、加权方式与中性化配置 JSON。';
COMMENT ON COLUMN stock.custom_factor_defs.direction IS '因子期望方向：+1 越大越优，-1 越小越优。';
COMMENT ON COLUMN stock.custom_factor_defs.minimum_decision_at IS '经波段白名单静态推导的最低合法决策波段。';
COMMENT ON COLUMN stock.custom_factor_defs.warmup_sessions IS '因子滚动窗口所需最小交易日预热会话数。';
COMMENT ON COLUMN stock.custom_factor_defs.required_fields_json IS '静态编译提取的权威数据湖依赖表列清单 JSON。';
COMMENT ON COLUMN stock.custom_factor_defs.formula_hash IS '规范化定义内容 SHA-256 指纹，用于缓存隔离与版本溯源。';
COMMENT ON COLUMN stock.custom_factor_defs.is_archived IS '是否已软归档隐藏（不影响既有历史试验引用）。';
COMMENT ON COLUMN stock.custom_factor_defs.created_at IS '自定义因子首次创建时间戳。';
COMMENT ON COLUMN stock.custom_factor_defs.updated_at IS '自定义因子最近更新时间戳。';
COMMENT ON CONSTRAINT custom_factor_defs_pkey ON stock.custom_factor_defs IS '自定义因子稳定标识主键约束。';
COMMENT ON CONSTRAINT ck_custom_factor_id_prefix ON stock.custom_factor_defs IS '限定自定义因子标识以 custom_ 前缀开头且为合法标识符。';
COMMENT ON CONSTRAINT ck_custom_factor_name_nonempty ON stock.custom_factor_defs IS '禁止空白自定义因子中文名称。';
COMMENT ON CONSTRAINT ck_custom_factor_def_kind ON stock.custom_factor_defs IS '限定自定义因子定义类型为公式或合成。';
COMMENT ON CONSTRAINT ck_custom_factor_payload ON stock.custom_factor_defs IS '确保公式型具备非空表达式且合成型具备配置载荷。';
COMMENT ON CONSTRAINT ck_custom_factor_direction ON stock.custom_factor_defs IS '限定因子方向仅取正负一。';
COMMENT ON CONSTRAINT ck_custom_factor_decision_at ON stock.custom_factor_defs IS '限定最低决策波段属于三类法定波段。';
COMMENT ON CONSTRAINT ck_custom_factor_warmup ON stock.custom_factor_defs IS '限定预热交易日会话数为零至五百之间的合理范围。';
COMMENT ON CONSTRAINT ck_custom_factor_hash ON stock.custom_factor_defs IS '限定公式哈希为 64 位小写十六进制 SHA-256。';
COMMENT ON INDEX stock.custom_factor_defs_pkey IS '自定义因子主键索引。';
COMMENT ON INDEX stock.idx_custom_factor_defs_active IS '按归档标记与更新时间倒序检索活跃自定义因子。';

COMMENT ON TABLE stock.strategy_configs IS '实战选股与轮动风控策略方案库，持久化五段式声明式策略配置。';
COMMENT ON COLUMN stock.strategy_configs.strategy_id IS '策略方案自增主键编号。';
COMMENT ON COLUMN stock.strategy_configs.name IS '策略方案名称。';
COMMENT ON COLUMN stock.strategy_configs.description IS '策略思路与适用市场环境备注。';
COMMENT ON COLUMN stock.strategy_configs.category_tag IS '策略分类标签，如趋势轮动、价值红利或小盘反转。';
COMMENT ON COLUMN stock.strategy_configs.decision_at IS '策略运行绑定的决策波段。';
COMMENT ON COLUMN stock.strategy_configs.config_json IS '完整五段式策略配置 JSON（池过滤、打分排序、调仓轮动、仓位与动态风控择时）。';
COMMENT ON COLUMN stock.strategy_configs.config_hash IS '策略配置规范化 SHA-256 指纹。';
COMMENT ON COLUMN stock.strategy_configs.is_starred IS '是否星标置顶收藏。';
COMMENT ON COLUMN stock.strategy_configs.created_at IS '策略方案首次创建时间戳。';
COMMENT ON COLUMN stock.strategy_configs.updated_at IS '策略方案最近更新时间戳。';
COMMENT ON CONSTRAINT strategy_configs_pkey ON stock.strategy_configs IS '策略方案主键约束。';
COMMENT ON CONSTRAINT ck_strategy_name_nonempty ON stock.strategy_configs IS '禁止空白策略名称。';
COMMENT ON CONSTRAINT ck_strategy_decision_at ON stock.strategy_configs IS '限定策略决策波段属于三类法定波段。';
COMMENT ON CONSTRAINT ck_strategy_config_object ON stock.strategy_configs IS '确保策略配置 JSON 顶层为对象结构。';
COMMENT ON CONSTRAINT ck_strategy_hash ON stock.strategy_configs IS '限定策略配置哈希为 64 位小写十六进制 SHA-256。';
COMMENT ON INDEX stock.strategy_configs_pkey IS '策略方案主键索引。';
COMMENT ON INDEX stock.idx_strategy_configs_updated IS '按星标与更新时间倒序检索策略方案列表。';

COMMENT ON TABLE stock.research_async_jobs IS '单机轻量异步量化研究任务队列与历史回测体检结果持久化存档表。';
COMMENT ON COLUMN stock.research_async_jobs.job_id IS '异步研究任务唯一 UUID 编号。';
COMMENT ON COLUMN stock.research_async_jobs.job_type IS '任务类型：单因子体检、实战策略回测、多因子相关性、组合仿真或事件统计。';
COMMENT ON COLUMN stock.research_async_jobs.title IS '任务可读标题，支持用户事后重命名便于复盘检索。';
COMMENT ON COLUMN stock.research_async_jobs.strategy_id IS '关联的策略方案编号，临时试跑或策略删除后为空。';
COMMENT ON COLUMN stock.research_async_jobs.factor_id IS '关联的主因子标识，非单因子任务可为空。';
COMMENT ON COLUMN stock.research_async_jobs.snapshot_seq IS '执行时锁定的数据湖快照序号，用于溯源复现。';
COMMENT ON COLUMN stock.research_async_jobs.schema_contract_version IS '执行时锁定快照的数据契约版本。';
COMMENT ON COLUMN stock.research_async_jobs.decision_at IS '任务执行的决策波段。';
COMMENT ON COLUMN stock.research_async_jobs.start_date IS '研究样本起始交易日。';
COMMENT ON COLUMN stock.research_async_jobs.end_date IS '研究信号截止交易日。';
COMMENT ON COLUMN stock.research_async_jobs.as_of_date IS '研究结算截止交易日。';
COMMENT ON COLUMN stock.research_async_jobs.request_json IS '任务提交时的完整请求参数快照 JSON。';
COMMENT ON COLUMN stock.research_async_jobs.status IS '任务状态：QUEUED/RUNNING/SUCCEEDED/FAILED/CANCELLED/INTERRUPTED。';
COMMENT ON COLUMN stock.research_async_jobs.progress_pct IS '任务执行进度百分比（0 至 100 整数）。';
COMMENT ON COLUMN stock.research_async_jobs.stage_label IS '当前执行阶段中文说明。';
COMMENT ON COLUMN stock.research_async_jobs.cancel_requested IS '用户是否已请求优雅取消该任务。';
COMMENT ON COLUMN stock.research_async_jobs.summary_json IS '轻量核心绩效或体检摘要 JSON，供历史列表快速加载。';
COMMENT ON COLUMN stock.research_async_jobs.result_json IS '完整研究报告 JSON（含日频净值曲线、归因与交易明细），供详情展示与 A/B 对比。';
COMMENT ON COLUMN stock.research_async_jobs.error_code IS '任务失败或中断时的结构化错误码。';
COMMENT ON COLUMN stock.research_async_jobs.error_message IS '任务失败或中断时的详细原因说明。';
COMMENT ON COLUMN stock.research_async_jobs.is_starred IS '是否星标收藏该历史回测或体检结果。';
COMMENT ON COLUMN stock.research_async_jobs.note IS '用户人工复盘笔记。';
COMMENT ON COLUMN stock.research_async_jobs.elapsed_ms IS '任务实际运行耗时（毫秒）。';
COMMENT ON COLUMN stock.research_async_jobs.created_at IS '任务入队创建时间戳。';
COMMENT ON COLUMN stock.research_async_jobs.started_at IS '工作线程实际开始执行时间戳。';
COMMENT ON COLUMN stock.research_async_jobs.finished_at IS '任务达到终态时间戳。';
COMMENT ON CONSTRAINT research_async_jobs_pkey ON stock.research_async_jobs IS '异步研究任务主键约束。';
COMMENT ON CONSTRAINT fk_research_jobs_strategy ON stock.research_async_jobs IS '外键关联策略方案库，策略删除时保留历史任务记录并将关联置空。';
COMMENT ON CONSTRAINT ck_research_jobs_type ON stock.research_async_jobs IS '限定异步研究任务的五类合法类型。';
COMMENT ON CONSTRAINT ck_research_jobs_title_nonempty ON stock.research_async_jobs IS '禁止空白研究任务标题。';
COMMENT ON CONSTRAINT ck_research_jobs_decision_at ON stock.research_async_jobs IS '限定任务波段为空或三类法定决策波段。';
COMMENT ON CONSTRAINT ck_research_jobs_dates ON stock.research_async_jobs IS '确保起止与结算交易日满足非递减先后关系。';
COMMENT ON CONSTRAINT ck_research_jobs_request_object ON stock.research_async_jobs IS '确保任务请求参数快照顶层为 JSON 对象。';
COMMENT ON CONSTRAINT ck_research_jobs_status ON stock.research_async_jobs IS '限定任务处于六种明确生命周期状态之一。';
COMMENT ON CONSTRAINT ck_research_jobs_progress ON stock.research_async_jobs IS '限定任务进度百分比处于 0 到 100 之间。';
COMMENT ON CONSTRAINT ck_research_jobs_elapsed ON stock.research_async_jobs IS '限定任务耗时为空或非负毫秒数。';
COMMENT ON INDEX stock.research_async_jobs_pkey IS '异步研究任务主键索引。';
COMMENT ON INDEX stock.idx_research_jobs_list IS '按创建时间倒序结合类型与状态筛选历史任务库。';
COMMENT ON INDEX stock.idx_research_jobs_strategy IS '按策略方案编号检索其全部历史回测记录。';
COMMENT ON INDEX stock.idx_research_jobs_factor IS '按因子标识检索其全部历史体检与回测记录。';
