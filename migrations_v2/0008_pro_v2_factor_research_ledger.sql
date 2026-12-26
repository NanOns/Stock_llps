-- 工作项 33。独立因子权威阶段、留出协议和不可变试验账本。
CREATE TABLE stock.factor_registry_state (
    factor_id TEXT PRIMARY KEY,
    factor_name TEXT NOT NULL,
    category TEXT NOT NULL,
    active_version TEXT NOT NULL,
    active_formula_hash TEXT NOT NULL,
    active_params_canonical_json TEXT NOT NULL,
    active_params_hash TEXT NOT NULL,
    active_neutralize_spec_hash TEXT NOT NULL,
    active_upstream_versions_hash TEXT NOT NULL,
    decision_at TEXT NOT NULL,
    current_stage TEXT NOT NULL DEFAULT 'DRAFT',
    verified_experiment_id BIGINT,
    shadow_experiment_id BIGINT,
    production_experiment_id BIGINT,
    promoted_at TIMESTAMPTZ,
    promoted_note TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_factor_registry_stage CHECK (current_stage IN ('DRAFT','VERIFIED','SHADOW','PRODUCTION','RETIRED')),
    CONSTRAINT ck_factor_registry_shadow CHECK (current_stage <> 'SHADOW' OR shadow_experiment_id IS NOT NULL),
    CONSTRAINT ck_factor_registry_production CHECK (current_stage <> 'PRODUCTION' OR (shadow_experiment_id IS NOT NULL AND production_experiment_id IS NOT NULL)),
    CONSTRAINT fk_factor_registry_verified FOREIGN KEY (verified_experiment_id) REFERENCES stock.factor_experiments(experiment_id),
    CONSTRAINT fk_factor_registry_shadow FOREIGN KEY (shadow_experiment_id) REFERENCES stock.factor_experiments(experiment_id),
    CONSTRAINT fk_factor_registry_production FOREIGN KEY (production_experiment_id) REFERENCES stock.factor_experiments(experiment_id)
);

CREATE TABLE stock.factor_holdout_plans (
    plan_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    factor_id TEXT NOT NULL,
    objective_key TEXT NOT NULL,
    formula_hash TEXT NOT NULL,
    train_end_date DATE NOT NULL,
    validation_start_date DATE NOT NULL,
    validation_end_date DATE NOT NULL,
    oos_settlement_cutoff_date DATE NOT NULL,
    planned_trial_budget INTEGER NOT NULL,
    consumed_trials INTEGER NOT NULL DEFAULT 0,
    holdout_consumed BOOLEAN NOT NULL DEFAULT FALSE,
    holdout_consumed_experiment_id BIGINT,
    status TEXT NOT NULL DEFAULT 'OPEN',
    reservation_token UUID,
    trial_config_hash TEXT,
    trial_identity_hash TEXT,
    started_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_holdout_factor FOREIGN KEY (factor_id) REFERENCES stock.factor_registry_state(factor_id),
    CONSTRAINT ck_holdout_scope CHECK (BTRIM(objective_key) <> '' AND train_end_date < validation_start_date AND validation_start_date <= validation_end_date AND validation_end_date <= oos_settlement_cutoff_date),
    CONSTRAINT ck_holdout_trial_budget CHECK (planned_trial_budget > 0 AND consumed_trials BETWEEN 0 AND planned_trial_budget),
    CONSTRAINT ck_holdout_lifecycle CHECK (status IN ('OPEN','IN_PROGRESS','HOLDOUT_CONSUMED','FAILED_UNEXPOSED','EXHAUSTED','VOIDED')),
    CONSTRAINT ck_holdout_consumed CHECK (holdout_consumed = (status = 'HOLDOUT_CONSUMED') AND holdout_consumed = (holdout_consumed_experiment_id IS NOT NULL)),
    CONSTRAINT ck_holdout_reservation CHECK ((status = 'IN_PROGRESS') = (reservation_token IS NOT NULL) AND (status NOT IN ('IN_PROGRESS','FAILED_UNEXPOSED','HOLDOUT_CONSUMED') OR (consumed_trials > 0 AND trial_config_hash IS NOT NULL AND trial_identity_hash IS NOT NULL)))
);

ALTER TABLE stock.factor_experiments
    ADD COLUMN IF NOT EXISTS factor_id TEXT,
    ADD COLUMN IF NOT EXISTS objective_key TEXT,
    ADD COLUMN IF NOT EXISTS factor_version TEXT,
    ADD COLUMN IF NOT EXISTS formula_hash TEXT,
    ADD COLUMN IF NOT EXISTS params_canonical_json TEXT,
    ADD COLUMN IF NOT EXISTS params_hash TEXT,
    ADD COLUMN IF NOT EXISTS neutralize_spec_hash TEXT,
    ADD COLUMN IF NOT EXISTS neutralize_spec_json TEXT,
    ADD COLUMN IF NOT EXISTS upstream_versions_hash TEXT,
    ADD COLUMN IF NOT EXISTS decision_at TEXT,
    ADD COLUMN IF NOT EXISTS engine_mode TEXT,
    ADD COLUMN IF NOT EXISTS pit_wave_tag TEXT,
    ADD COLUMN IF NOT EXISTS corporate_action_mode TEXT,
    ADD COLUMN IF NOT EXISTS sample_origin TEXT,
    ADD COLUMN IF NOT EXISTS snapshot_seq BIGINT,
    ADD COLUMN IF NOT EXISTS snapshot_id TEXT,
    ADD COLUMN IF NOT EXISTS schema_contract_version TEXT,
    ADD COLUMN IF NOT EXISTS holdout_plan_id BIGINT,
    ADD COLUMN IF NOT EXISTS oos_settlement_cutoff_date DATE,
    ADD COLUMN IF NOT EXISTS trial_seq_in_plan INTEGER,
    ADD COLUMN IF NOT EXISTS holdout_reuse_flag BOOLEAN,
    ADD COLUMN IF NOT EXISTS multiple_testing_trials INTEGER,
    ADD COLUMN IF NOT EXISTS double_cost_passed BOOLEAN,
    ADD COLUMN IF NOT EXISTS leakage_check_passed BOOLEAN,
    ADD COLUMN IF NOT EXISTS promotion_eligible BOOLEAN,
    ADD CONSTRAINT fk_factor_experiments_holdout FOREIGN KEY (holdout_plan_id) REFERENCES stock.factor_holdout_plans(plan_id),
    ADD CONSTRAINT ck_factor_experiments_origin CHECK (sample_origin IS NULL OR sample_origin IN ('REAL_LAKE','SYNTHETIC_TEST')),
    ADD CONSTRAINT ck_factor_experiments_engine CHECK (engine_mode IS NULL OR engine_mode IN ('SIGNAL_STATS','PORTFOLIO_SIM','RESEARCH_PIPELINE')),
    ADD CONSTRAINT ck_factor_experiments_action CHECK (corporate_action_mode IS NULL OR corporate_action_mode IN ('STRICT_DIVIDEND_LEDGER','SIMPLIFIED_EX_DATE_APPROX')),
    ADD CONSTRAINT ck_factor_experiments_promotion CHECK (promotion_eligible IS NOT TRUE OR (sample_origin IS NOT DISTINCT FROM 'REAL_LAKE' AND corporate_action_mode IS NOT DISTINCT FROM 'STRICT_DIVIDEND_LEDGER' AND holdout_reuse_flag IS FALSE)),
    ADD CONSTRAINT uq_factor_trial_in_plan UNIQUE (holdout_plan_id, trial_seq_in_plan);

ALTER TABLE stock.factor_holdout_plans
    ADD CONSTRAINT fk_holdout_consumed_experiment FOREIGN KEY (holdout_consumed_experiment_id) REFERENCES stock.factor_experiments(experiment_id);

CREATE INDEX idx_holdout_scope_window
    ON stock.factor_holdout_plans (factor_id, objective_key, validation_start_date, oos_settlement_cutoff_date)
    WHERE status IN ('IN_PROGRESS','HOLDOUT_CONSUMED');
COMMENT ON INDEX stock.idx_holdout_scope_window IS '按因子目标定位执行中和已消费留出窗的重叠区间。';
COMMENT ON INDEX stock.uq_factor_trial_in_plan IS '留出计划正式试验序号唯一索引。';
COMMENT ON INDEX stock.factor_registry_state_pkey IS '因子稳定标识主键索引。';
COMMENT ON INDEX stock.factor_holdout_plans_pkey IS '留出计划编号主键索引。';

COMMENT ON TABLE stock.factor_registry_state IS '因子当前唯一生产配置与阶段，绑定已验证、影子及正式证据。';
COMMENT ON COLUMN stock.factor_registry_state.factor_id IS '稳定因子标识。';
COMMENT ON COLUMN stock.factor_registry_state.factor_name IS '当前因子的中文名称。';
COMMENT ON COLUMN stock.factor_registry_state.category IS '当前因子的注册类别。';
COMMENT ON COLUMN stock.factor_registry_state.active_version IS '当前生效的原生插件版本。';
COMMENT ON COLUMN stock.factor_registry_state.active_formula_hash IS '当前生效的公式内容指纹。';
COMMENT ON COLUMN stock.factor_registry_state.active_params_canonical_json IS '当前生效的规范参数 JSON 文本。';
COMMENT ON COLUMN stock.factor_registry_state.active_params_hash IS '当前生效的参数指纹。';
COMMENT ON COLUMN stock.factor_registry_state.active_neutralize_spec_hash IS '当前生效的中性化配置指纹。';
COMMENT ON COLUMN stock.factor_registry_state.active_upstream_versions_hash IS '当前生效的上游插件版本指纹。';
COMMENT ON COLUMN stock.factor_registry_state.decision_at IS '当前生效决策时间波段。';
COMMENT ON COLUMN stock.factor_registry_state.current_stage IS '当前权威阶段，草稿、验证、影子、正式或退役。';
COMMENT ON COLUMN stock.factor_registry_state.verified_experiment_id IS '已验证的试验编号，未验证为空。';
COMMENT ON COLUMN stock.factor_registry_state.shadow_experiment_id IS '当前影子证据试验编号，未进入影子为空。';
COMMENT ON COLUMN stock.factor_registry_state.production_experiment_id IS '正式晋级所绑定的试验编号，未晋级为空。';
COMMENT ON COLUMN stock.factor_registry_state.promoted_at IS '最近一次晋级的时间戳，未晋级为空。';
COMMENT ON COLUMN stock.factor_registry_state.promoted_note IS '人工晋级确认理由，未晋级为空。';
COMMENT ON COLUMN stock.factor_registry_state.updated_at IS '登记或状态更新时刻。';
COMMENT ON CONSTRAINT factor_registry_state_pkey ON stock.factor_registry_state IS '因子稳定标识的权威主键。';
COMMENT ON CONSTRAINT ck_factor_registry_stage ON stock.factor_registry_state IS '限定五种因子研究阶段。';
COMMENT ON CONSTRAINT ck_factor_registry_shadow ON stock.factor_registry_state IS '影子阶段必须绑定影子试验。';
COMMENT ON CONSTRAINT ck_factor_registry_production ON stock.factor_registry_state IS '正式阶段必须同时有影子和正式试验。';
COMMENT ON CONSTRAINT fk_factor_registry_verified ON stock.factor_registry_state IS '已验证试验编号须存在。';
COMMENT ON CONSTRAINT fk_factor_registry_shadow ON stock.factor_registry_state IS '影子试验编号须存在。';
COMMENT ON CONSTRAINT fk_factor_registry_production ON stock.factor_registry_state IS '正式试验编号须存在。';

COMMENT ON TABLE stock.factor_holdout_plans IS '按因子和研究目标预登记训练、留出和结清窗，记录占用、消费和恢复状态。';
COMMENT ON COLUMN stock.factor_holdout_plans.plan_id IS '预登记计划编号。';
COMMENT ON COLUMN stock.factor_holdout_plans.factor_id IS '研究对象因子标识。';
COMMENT ON COLUMN stock.factor_holdout_plans.objective_key IS '研究目标及比较股票池的稳定业务键。';
COMMENT ON COLUMN stock.factor_holdout_plans.formula_hash IS '预登记时的公式内容指纹。';
COMMENT ON COLUMN stock.factor_holdout_plans.train_end_date IS '训练决策样本最后允许日期。';
COMMENT ON COLUMN stock.factor_holdout_plans.validation_start_date IS '留出首个允许决策日期。';
COMMENT ON COLUMN stock.factor_holdout_plans.validation_end_date IS '留出最后允许决策日期。';
COMMENT ON COLUMN stock.factor_holdout_plans.oos_settlement_cutoff_date IS '留出样本最多允许追踪到的结清日期。';
COMMENT ON COLUMN stock.factor_holdout_plans.planned_trial_budget IS '预登记的多重检验试验次数上限。';
COMMENT ON COLUMN stock.factor_holdout_plans.consumed_trials IS '已占用的正式留出试验次数，恢复同一占用不重计。';
COMMENT ON COLUMN stock.factor_holdout_plans.holdout_consumed IS '留出指标是否已落账或暴露，消费后永久为真。';
COMMENT ON COLUMN stock.factor_holdout_plans.holdout_consumed_experiment_id IS '唯一消费本留出窗的试验编号，未消费为空。';
COMMENT ON COLUMN stock.factor_holdout_plans.status IS '留出窗阶段，开放、占用中、已消费、未暴露失败、预算耗尽或作废。';
COMMENT ON COLUMN stock.factor_holdout_plans.reservation_token IS '当前占用的防陈旧写入令牌，未占用为空。';
COMMENT ON COLUMN stock.factor_holdout_plans.trial_config_hash IS '本次占用的试验参数及环境指纹，未占用为空。';
COMMENT ON COLUMN stock.factor_holdout_plans.trial_identity_hash IS '占用时锁定的七维因子配置指纹，供落账、恢复及晋级再次核验。';
COMMENT ON COLUMN stock.factor_holdout_plans.started_at IS '最近一次占用的起始时间戳，未占用为空。';
COMMENT ON COLUMN stock.factor_holdout_plans.created_at IS '计划首次登记时间戳。';
COMMENT ON COLUMN stock.factor_holdout_plans.updated_at IS '计划状态最后更新时间戳。';
COMMENT ON CONSTRAINT factor_holdout_plans_pkey ON stock.factor_holdout_plans IS '预登记计划主键。';
COMMENT ON CONSTRAINT fk_holdout_factor ON stock.factor_holdout_plans IS '留出计划绑定已登记因子。';
COMMENT ON CONSTRAINT ck_holdout_scope ON stock.factor_holdout_plans IS '固定目标并按训练留出及结清切分时间窗。';
COMMENT ON CONSTRAINT ck_holdout_trial_budget ON stock.factor_holdout_plans IS '消费试验次数必须在预算内。';
COMMENT ON CONSTRAINT ck_holdout_lifecycle ON stock.factor_holdout_plans IS '限定留出预登记与恢复阶段。';
COMMENT ON CONSTRAINT ck_holdout_consumed ON stock.factor_holdout_plans IS '已消费状态与唯一消费试验必须同步。';
COMMENT ON CONSTRAINT ck_holdout_reservation ON stock.factor_holdout_plans IS '占用和恢复保留已定的试验配置。';
COMMENT ON CONSTRAINT fk_holdout_consumed_experiment ON stock.factor_holdout_plans IS '留出窗消费引用独立试验账本。';

COMMENT ON COLUMN stock.factor_experiments.stage IS '本次试验发起时的只读阶段快照，当前权威阶段取因子登记表。';
COMMENT ON COLUMN stock.factor_experiments.factor_id IS '原生因子稳定标识，旧版试验可为空。';
COMMENT ON COLUMN stock.factor_experiments.objective_key IS '目标及股票池稳定业务键，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.factor_version IS '本次试验固定插件版本，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.formula_hash IS '本次试验公式指纹，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.params_canonical_json IS '本次试验规范参数 JSON 文本，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.params_hash IS '本次试验参数指纹，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.neutralize_spec_hash IS '本次试验中性化设定指纹，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.neutralize_spec_json IS '中性化配置的规范 JSON 文本，供影子复算。';
COMMENT ON COLUMN stock.factor_experiments.upstream_versions_hash IS '本次试验的上游插件版本指纹，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.decision_at IS '本次试验的使用决策波段，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.engine_mode IS '本次试验计算入口，信号统计、组合模拟或研究流水线。';
COMMENT ON COLUMN stock.factor_experiments.pit_wave_tag IS '因子点时证据质量标签，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.corporate_action_mode IS '公司行动交割口径，四日严格账或除权日简化近似。';
COMMENT ON COLUMN stock.factor_experiments.sample_origin IS '数据来源标识，正式湖或合成验收，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.snapshot_seq IS '唯一绑定的快照序号，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.snapshot_id IS '试验快照目录标识，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.schema_contract_version IS '快照物理契约版本，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.holdout_plan_id IS '所关联预登记留出计划编号，旧版可为空。';
COMMENT ON COLUMN stock.factor_experiments.oos_settlement_cutoff_date IS '预登记留出收益结清截止日期。';
COMMENT ON COLUMN stock.factor_experiments.trial_seq_in_plan IS '正式占用的试验序号，探索性拒绝记录可为空。';
COMMENT ON COLUMN stock.factor_experiments.holdout_reuse_flag IS '是否触及已消费留出窗，复用不得晋级。';
COMMENT ON COLUMN stock.factor_experiments.multiple_testing_trials IS '纳入多重检验校正的预登记试验次数。';
COMMENT ON COLUMN stock.factor_experiments.double_cost_passed IS '双倍佣金及滑点下的留出表现是否通过。';
COMMENT ON COLUMN stock.factor_experiments.leakage_check_passed IS '自动化波段取证及未来截断检查是否通过。';
COMMENT ON COLUMN stock.factor_experiments.promotion_eligible IS '本次试验是否可进入正式晋级审核，仍须事务守卫。';
COMMENT ON CONSTRAINT fk_factor_experiments_holdout ON stock.factor_experiments IS '本次试验引用预登记留出计划。';
COMMENT ON CONSTRAINT ck_factor_experiments_origin ON stock.factor_experiments IS '正式湖和合成样本严格分流。';
COMMENT ON CONSTRAINT ck_factor_experiments_engine ON stock.factor_experiments IS '试验模式必须为已登记入口。';
COMMENT ON CONSTRAINT ck_factor_experiments_action ON stock.factor_experiments IS '公司行动交割模式显式登记。';
COMMENT ON CONSTRAINT ck_factor_experiments_promotion ON stock.factor_experiments IS '合成样本、简化分红或留出复用不可晋级，空值亦拒绝。';
COMMENT ON CONSTRAINT uq_factor_trial_in_plan ON stock.factor_experiments IS '每个留出计划的正式试验序号只允许落账一次。';
