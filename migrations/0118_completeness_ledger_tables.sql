-- 前向迁移 0118：建设双层数据完整度记录表（Data Completeness Ledger）。
-- 1. stock.source_session_completeness：第一层 6 个来源域 × 业务日完成态与 QFQ 增量除权待检状态、TDX 双侧快照绑定。
-- 2. stock.module_session_completeness：第二/三层派生模块 × 稳定业务子键 × 目标交易日完成态与到期水位。
-- 严格满足 AGENTS.md A10/A11（单列 BIGINT IDENTITY 主键、最短业务唯一键、全表全列中文注释）与 R5 跨列 CHECK 约束。

CREATE TABLE stock.source_session_completeness (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_domain TEXT NOT NULL CHECK (
        source_domain IN (
            'BAOSTOCK_RAW',
            'BAOSTOCK_QFQ',
            'BAOSTOCK_UNIVERSE',
            'BAOSTOCK_STOCK_BASIC',
            'BAOSTOCK_MARKET_INDICES',
            'TDX_SECTOR_MEMBERS'
        )
    ),
    session_date DATE NOT NULL,
    completeness_status TEXT NOT NULL CHECK (
        completeness_status IN ('COMPLETE', 'INCOMPLETE', 'STALE')
    ),
    expected_entity_count INTEGER NULL CHECK (
        expected_entity_count IS NULL OR expected_entity_count >= 0
    ),
    actual_entity_count INTEGER NOT NULL DEFAULT 0 CHECK (actual_entity_count >= 0),
    exdiv_check_status TEXT NOT NULL DEFAULT 'NOT_APPLICABLE' CHECK (
        exdiv_check_status IN ('NOT_APPLICABLE', 'PENDING', 'CLEAN', 'REBASE_REQUIRED')
    ),
    exdiv_pending_symbol_count INTEGER NOT NULL DEFAULT 0 CHECK (exdiv_pending_symbol_count >= 0),
    industry_snapshot_id BIGINT NULL,
    concept_snapshot_id BIGINT NULL,
    industry_completeness_status TEXT NULL CHECK (
        industry_completeness_status IS NULL
        OR industry_completeness_status IN ('COMPLETE', 'INCOMPLETE', 'STALE')
    ),
    concept_completeness_status TEXT NULL CHECK (
        concept_completeness_status IS NULL
        OR concept_completeness_status IN ('COMPLETE', 'INCOMPLETE', 'STALE')
    ),
    calendar_revision TEXT NULL,
    invalidated_reason TEXT NULL,
    last_verified_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT source_session_completeness_uq UNIQUE (source_domain, session_date),
    CONSTRAINT source_session_completeness_exdiv_domain_chk CHECK (
        (source_domain = 'BAOSTOCK_QFQ' AND exdiv_check_status <> 'NOT_APPLICABLE')
        OR (
            source_domain <> 'BAOSTOCK_QFQ'
            AND exdiv_check_status = 'NOT_APPLICABLE'
            AND exdiv_pending_symbol_count = 0
        )
    ),
    CONSTRAINT source_session_completeness_tdx_pair_chk CHECK (
        (
            source_domain <> 'TDX_SECTOR_MEMBERS'
            AND industry_snapshot_id IS NULL
            AND concept_snapshot_id IS NULL
            AND industry_completeness_status IS NULL
            AND concept_completeness_status IS NULL
        )
        OR (
            source_domain = 'TDX_SECTOR_MEMBERS'
            AND (
                completeness_status <> 'COMPLETE'
                OR (
                    industry_snapshot_id IS NOT NULL
                    AND concept_snapshot_id IS NOT NULL
                    AND industry_completeness_status IS NOT DISTINCT FROM 'COMPLETE'
                    AND concept_completeness_status IS NOT DISTINCT FROM 'COMPLETE'
                )
            )
        )
    )
);

COMMENT ON TABLE stock.source_session_completeness IS
    '第一层来源域按业务日维度的数据完整度状态台账；覆盖双坐标价格、逐日名录、证券基础资料、大盘指数与 TDX 板块成员，与来源事实同事务维护。';
COMMENT ON COLUMN stock.source_session_completeness.id IS
    '单列自增代理主键（BIGINT IDENTITY）。';
COMMENT ON COLUMN stock.source_session_completeness.source_domain IS
    '第一层来源域标识：BAOSTOCK_RAW（未复权日线）、BAOSTOCK_QFQ（前复权日线）、BAOSTOCK_UNIVERSE（逐日名录）、BAOSTOCK_STOCK_BASIC（证券基础资料与展示名）、BAOSTOCK_MARKET_INDICES（7只大盘指数）、TDX_SECTOR_MEMBERS（TDX行业与GN概念成员）。';
COMMENT ON COLUMN stock.source_session_completeness.session_date IS
    '业务交易日（对于 BAOSTOCK_STOCK_BASIC 记录真实捕获/刷新业务日，不为每个交易日无意义复制）。';
COMMENT ON COLUMN stock.source_session_completeness.completeness_status IS
    '当前有效完成状态：COMPLETE（严格独立键闭合完成）、INCOMPLETE（未完成或部分失败）、STALE（上游或参数变更导致需重核/重采）；无行表示 NOT_COMPUTED。';
COMMENT ON COLUMN stock.source_session_completeness.expected_entity_count IS
    '独立预期实体数量（单位：只/条）；期望未知时严格为 NULL，严禁默认填 0；合法零须由独立总体证明。';
COMMENT ON COLUMN stock.source_session_completeness.actual_entity_count IS
    '实际已落库且通过质量准入的实体数量（单位：只/条，非负整数）。';
COMMENT ON COLUMN stock.source_session_completeness.exdiv_check_status IS
    '仅对 BAOSTOCK_QFQ 有效的日级增量除权检测状态：PENDING（待检）、CLEAN（当日全部合格股票经济连续性已证）、REBASE_REQUIRED（已检出需换基）；非 QFQ 域固定为 NOT_APPLICABLE。';
COMMENT ON COLUMN stock.source_session_completeness.exdiv_pending_symbol_count IS
    '仅展示用途的待检/需换基证券参考计数（单位：只，非负整数）；绝不作为重启恢复或定位脏股的依据，非 QFQ 域固定为 0。';
COMMENT ON COLUMN stock.source_session_completeness.industry_snapshot_id IS
    '仅 TDX_SECTOR_MEMBERS 填充的行业侧快照 ID 溯源绑定，非 TDX 域必须为 NULL。';
COMMENT ON COLUMN stock.source_session_completeness.concept_snapshot_id IS
    '仅 TDX_SECTOR_MEMBERS 填充的 GN 概念侧快照 ID 溯源绑定，非 TDX 域必须为 NULL。';
COMMENT ON COLUMN stock.source_session_completeness.industry_completeness_status IS
    '仅 TDX_SECTOR_MEMBERS 填充的行业侧独立完整度状态（COMPLETE/INCOMPLETE/STALE），单侧完成绝不推出另一侧完成。';
COMMENT ON COLUMN stock.source_session_completeness.concept_completeness_status IS
    '仅 TDX_SECTOR_MEMBERS 填充的 GN 概念侧独立完整度状态（COMPLETE/INCOMPLETE/STALE），总体 COMPLETE 时双侧均须为 COMPLETE。';
COMMENT ON COLUMN stock.source_session_completeness.calendar_revision IS
    '核验时使用的官方交易日历修订标识（溯源元数据，空值表示不依赖特定日历版本）。';
COMMENT ON COLUMN stock.source_session_completeness.invalidated_reason IS
    '状态为 STALE 或 INCOMPLETE 时的中文/错误码失效原因说明，COMPLETE 时为 NULL。';
COMMENT ON COLUMN stock.source_session_completeness.last_verified_at IS
    '最近一次严格独立核验或同事务写回完成的带时区时间戳（TIMESTAMPTZ）。';
COMMENT ON COLUMN stock.source_session_completeness.updated_at IS
    '本记录最近一次更新的带时区时间戳（TIMESTAMPTZ）。';

CREATE INDEX source_session_completeness_exdiv_pending_idx
    ON stock.source_session_completeness (session_date)
    WHERE source_domain = 'BAOSTOCK_QFQ'
      AND exdiv_check_status IN ('PENDING', 'REBASE_REQUIRED');

COMMENT ON INDEX stock.source_session_completeness_exdiv_pending_idx IS
    '针对 BAOSTOCK_QFQ 待检及需换基日期的部分索引，支持规划期毫秒级读取增量除权待检日集合。';


CREATE TABLE stock.module_session_completeness (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    module_code TEXT NOT NULL,
    scope_key TEXT NOT NULL DEFAULT 'DEFAULT',
    target_session DATE NOT NULL,
    completeness_status TEXT NOT NULL CHECK (
        completeness_status IN ('COMPLETE', 'INCOMPLETE', 'NOT_DUE', 'STALE')
    ),
    row_count INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    expected_row_count INTEGER NULL CHECK (
        expected_row_count IS NULL OR expected_row_count >= 0
    ),
    calendar_revision TEXT NULL,
    profile_history_session_count INTEGER NULL CHECK (
        profile_history_session_count IS NULL OR profile_history_session_count >= 1
    ),
    d1_history_session_count INTEGER NULL CHECK (
        d1_history_session_count IS NULL OR d1_history_session_count >= 1
    ),
    industry_snapshot_id BIGINT NULL,
    concept_snapshot_id BIGINT NULL,
    due_cutoff_session DATE NULL,
    invalidated_reason TEXT NULL,
    last_verified_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT module_session_completeness_uq UNIQUE (module_code, scope_key, target_session),
    CONSTRAINT module_session_completeness_scope_key_chk CHECK (
        (module_code NOT IN ('FORMAL_COHORT', 'FEP_BASELINE'))
        OR (scope_key <> 'DEFAULT' AND length(trim(scope_key)) > 0)
    ),
    CONSTRAINT module_session_completeness_due_cutoff_chk CHECK (
        due_cutoff_session IS NULL
        OR module_code IN (
            'FORWARD_PATH',
            'SECTOR_FOLLOWUP',
            'FORMAL_STRUCTURE_EVENTS',
            'FORMAL_BENCHMARK_M5',
            'FORMAL_COHORT',
            'FEP_BASELINE'
        )
    )
);

COMMENT ON TABLE stock.module_session_completeness IS
    '第二/三层派生模块按稳定业务子键与目标交易日维度的完成态台账；单 PG 单事实同事务维护，无记录行即 NOT_COMPUTED。';
COMMENT ON COLUMN stock.module_session_completeness.id IS
    '单列自增代理主键（BIGINT IDENTITY）。';
COMMENT ON COLUMN stock.module_session_completeness.module_code IS
    '派生模块业务标识（如 CORE_PROFILE、CROSS_SECTION、FORWARD_PATH、FORMAL_COHORT、FEP_BASELINE 等）。';
COMMENT ON COLUMN stock.module_session_completeness.scope_key IS
    '稳定业务子键：普通单日模块为 DEFAULT；FORMAL_COHORT 为具体 rule_id；FEP_BASELINE 为稳定 T0 子键或 EQUAL_DATE:<start>..<end>（严禁放入可变 cutoff）。';
COMMENT ON COLUMN stock.module_session_completeness.target_session IS
    '目标业务交易日（对于 FEP_BASELINE 区间键固定为 end_session）。';
COMMENT ON COLUMN stock.module_session_completeness.completeness_status IS
    '当前有效完成状态：COMPLETE（完整有效）、INCOMPLETE（未完成/部分失败）、NOT_DUE（未来未到期）、STALE（上游修订失效待替换）；无行即 NOT_COMPUTED。';
COMMENT ON COLUMN stock.module_session_completeness.row_count IS
    '实际写入且通过读回核验的事实行数（单位：行，合法零结果为 0）。';
COMMENT ON COLUMN stock.module_session_completeness.expected_row_count IS
    '独立推导的预期行数（单位：行）；预期未知时为 NULL，合法零须由独立总体证明。';
COMMENT ON COLUMN stock.module_session_completeness.calendar_revision IS
    '计算时绑定的官方交易日历修订标识（溯源元数据）。';
COMMENT ON COLUMN stock.module_session_completeness.profile_history_session_count IS
    '涉及画像历史窗口模块的历史会话长度参数（单位：交易日），不适用时为 NULL。';
COMMENT ON COLUMN stock.module_session_completeness.d1_history_session_count IS
    '涉及 D1 历史窗口模块的历史会话长度参数（单位：交易日），不适用时为 NULL。';
COMMENT ON COLUMN stock.module_session_completeness.industry_snapshot_id IS
    '依赖板块快照模块的行业侧快照 ID 绑定，不依赖板块的模块为 NULL。';
COMMENT ON COLUMN stock.module_session_completeness.concept_snapshot_id IS
    '依赖板块快照模块的 GN 概念侧快照 ID 绑定，不依赖板块的模块为 NULL。';
COMMENT ON COLUMN stock.module_session_completeness.due_cutoff_session IS
    '仅到期递增型模块有效的已核验到期截止日；须在全部已到期业务键、质量、多表与固定成员完整核验后推进，严禁越过空洞。';
COMMENT ON COLUMN stock.module_session_completeness.invalidated_reason IS
    '状态为 STALE 或 INCOMPLETE 时的失效或未完成原因说明，COMPLETE 时为 NULL。';
COMMENT ON COLUMN stock.module_session_completeness.last_verified_at IS
    '最近一次严格独立核验或同事务写入完成的带时区时间戳（TIMESTAMPTZ）。';
COMMENT ON COLUMN stock.module_session_completeness.updated_at IS
    '本记录最近一次更新的带时区时间戳（TIMESTAMPTZ）。';

CREATE INDEX module_session_completeness_status_idx
    ON stock.module_session_completeness (completeness_status, module_code, target_session);

COMMENT ON INDEX stock.module_session_completeness_status_idx IS
    '按完成状态、模块标识与目标交易日查询的复合索引，加速规划期与待修清单检索。';
