CREATE TABLE stock.catalyst_event (
    catalyst_event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    title text NOT NULL,
    subject text NOT NULL,
    event_type text NOT NULL,
    action text NOT NULL,
    object_text text NOT NULL,
    source_domain text NOT NULL CHECK (source_domain IN ('POLICY', 'INDUSTRY', 'COMPANY_DISCLOSURE', 'OVERSEAS')),
    source_native_key text NOT NULL,
    published_at timestamptz,
    published_date date,
    first_seen_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    fact_summary text NOT NULL,
    verification_status text NOT NULL CHECK (verification_status IN ('UNVERIFIED', 'PARTIAL', 'VERIFIED', 'DISPUTED')),
    related_event_id bigint REFERENCES stock.catalyst_event(catalyst_event_id),
    relation_type text CHECK (relation_type IN ('REVISION', 'PROGRESS', 'COUNTER')),
    UNIQUE (source_domain, source_native_key),
    CHECK (accepted_at >= first_seen_at),
    CHECK ((related_event_id IS NULL) = (relation_type IS NULL))
);
COMMENT ON TABLE stock.catalyst_event IS '共享公开事件事实';
COMMENT ON COLUMN stock.catalyst_event.catalyst_event_id IS '事件内部数字标识';
COMMENT ON COLUMN stock.catalyst_event.title IS '事件标题';
COMMENT ON COLUMN stock.catalyst_event.subject IS '发生事实的主体';
COMMENT ON COLUMN stock.catalyst_event.event_type IS '事件类型';
COMMENT ON COLUMN stock.catalyst_event.action IS '已陈述的行动';
COMMENT ON COLUMN stock.catalyst_event.object_text IS '行动涉及对象';
COMMENT ON COLUMN stock.catalyst_event.source_domain IS '来源检索域';
COMMENT ON COLUMN stock.catalyst_event.source_native_key IS '来源公告编号或可核的等效稳定键';
COMMENT ON COLUMN stock.catalyst_event.published_at IS '确切公开时刻，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_event.published_date IS '仅日期精度的公开日，未知为NULL';
COMMENT ON COLUMN stock.catalyst_event.first_seen_at IS '本应用首次收到的真实时钟';
COMMENT ON COLUMN stock.catalyst_event.accepted_at IS '本应用接受写入时钟';
COMMENT ON COLUMN stock.catalyst_event.fact_summary IS '源事实的简要陈述';
COMMENT ON COLUMN stock.catalyst_event.verification_status IS '事实核证状态';
COMMENT ON COLUMN stock.catalyst_event.related_event_id IS '真实引用的相关事件，缺则NULL';
COMMENT ON COLUMN stock.catalyst_event.relation_type IS '新增事实与原事件的修订、升级或反证关系，缺则NULL';

CREATE TABLE stock.catalyst_evidence (
    evidence_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    catalyst_event_id bigint NOT NULL REFERENCES stock.catalyst_event(catalyst_event_id),
    url text NOT NULL,
    normalized_url text NOT NULL,
    source_name text NOT NULL,
    source_kind text NOT NULL,
    title text NOT NULL,
    published_at timestamptz,
    published_date date,
    retrieved_at timestamptz,
    first_seen_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    access_status text NOT NULL CHECK (access_status IN ('UNVERIFIED', 'ACCESSED', 'INACCESSIBLE')),
    supports_fact text NOT NULL,
    stance text NOT NULL CHECK (stance IN ('SUPPORT', 'COUNTER', 'CONTEXT')),
    UNIQUE (catalyst_event_id, normalized_url),
    UNIQUE (catalyst_event_id, evidence_id),
    CHECK (accepted_at >= first_seen_at)
);
COMMENT ON TABLE stock.catalyst_evidence IS '支撑事件的外部公开证据引用';
COMMENT ON COLUMN stock.catalyst_evidence.evidence_id IS '证据内部数字标识';
COMMENT ON COLUMN stock.catalyst_evidence.catalyst_event_id IS '证据真实所属事件';
COMMENT ON COLUMN stock.catalyst_evidence.url IS '用户可打开的原文页面网址';
COMMENT ON COLUMN stock.catalyst_evidence.normalized_url IS '同事件内用于证据去重的规范网址';
COMMENT ON COLUMN stock.catalyst_evidence.source_name IS '原文来源名';
COMMENT ON COLUMN stock.catalyst_evidence.source_kind IS '监管、公司披露或媒体等来源类别';
COMMENT ON COLUMN stock.catalyst_evidence.title IS '原文标题';
COMMENT ON COLUMN stock.catalyst_evidence.published_at IS '有证原文公开时刻，缺证NULL';
COMMENT ON COLUMN stock.catalyst_evidence.published_date IS '原文公开日期，缺证NULL';
COMMENT ON COLUMN stock.catalyst_evidence.retrieved_at IS '可信工具取得原文的实际时钟，未知NULL';
COMMENT ON COLUMN stock.catalyst_evidence.first_seen_at IS '应用首收时钟';
COMMENT ON COLUMN stock.catalyst_evidence.accepted_at IS '应用接受时钟';
COMMENT ON COLUMN stock.catalyst_evidence.access_status IS '实际来源读取状态';
COMMENT ON COLUMN stock.catalyst_evidence.supports_fact IS '此证据支持或质疑的具体陈述';
COMMENT ON COLUMN stock.catalyst_evidence.stance IS '支持、反证或背景';

CREATE TABLE stock.catalyst_theme (
    theme_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE,
    scope_description text NOT NULL,
    aliases text[] NOT NULL DEFAULT '{}',
    first_seen_at timestamptz NOT NULL
);
COMMENT ON TABLE stock.catalyst_theme IS '事件催化共享主题';
COMMENT ON COLUMN stock.catalyst_theme.theme_id IS '主题数字标识';
COMMENT ON COLUMN stock.catalyst_theme.name IS '稳定主题名';
COMMENT ON COLUMN stock.catalyst_theme.scope_description IS '主题覆盖范围';
COMMENT ON COLUMN stock.catalyst_theme.aliases IS '同义主题词，不由新闻命中次数生成';
COMMENT ON COLUMN stock.catalyst_theme.first_seen_at IS '应用首次建立主题时刻';

CREATE TABLE stock.catalyst_theme_event (
    theme_id bigint NOT NULL REFERENCES stock.catalyst_theme(theme_id),
    catalyst_event_id bigint NOT NULL REFERENCES stock.catalyst_event(catalyst_event_id),
    role text NOT NULL CHECK (role IN ('ORIGIN', 'PROGRESS', 'COUNTER', 'EVIDENCE')),
    linked_at timestamptz NOT NULL,
    PRIMARY KEY (theme_id, catalyst_event_id)
);
COMMENT ON TABLE stock.catalyst_theme_event IS '主题与真实公开事件关联';
COMMENT ON COLUMN stock.catalyst_theme_event.theme_id IS '所属主题';
COMMENT ON COLUMN stock.catalyst_theme_event.catalyst_event_id IS '实际公开事件';
COMMENT ON COLUMN stock.catalyst_theme_event.role IS '起因、进展、反证或证据';
COMMENT ON COLUMN stock.catalyst_theme_event.linked_at IS '关系最早真实登记时刻';

CREATE TABLE stock.catalyst_stock_relation (
    catalyst_event_id bigint NOT NULL,
    source_symbol text NOT NULL,
    relation_kind text NOT NULL CHECK (relation_kind IN ('DIRECT', 'INDIRECT', 'CONCEPT', 'UNKNOWN')),
    direction text NOT NULL,
    mechanism text NOT NULL,
    evidence_id bigint NOT NULL,
    confidence text NOT NULL,
    linked_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (catalyst_event_id, source_symbol),
    FOREIGN KEY (catalyst_event_id, evidence_id) REFERENCES stock.catalyst_evidence(catalyst_event_id, evidence_id),
    CHECK (updated_at >= linked_at)
);
COMMENT ON TABLE stock.catalyst_stock_relation IS '事件与来源证券的可核关系';
COMMENT ON COLUMN stock.catalyst_stock_relation.catalyst_event_id IS '关联事件';
COMMENT ON COLUMN stock.catalyst_stock_relation.source_symbol IS '业务日期内的来源证券代码';
COMMENT ON COLUMN stock.catalyst_stock_relation.relation_kind IS '传导关系类别';
COMMENT ON COLUMN stock.catalyst_stock_relation.direction IS '传导方向或未知';
COMMENT ON COLUMN stock.catalyst_stock_relation.mechanism IS '公司暴露与传导机制';
COMMENT ON COLUMN stock.catalyst_stock_relation.evidence_id IS '归属于事件的关系证据';
COMMENT ON COLUMN stock.catalyst_stock_relation.confidence IS '公司关系置信等级，独立于来源品质';
COMMENT ON COLUMN stock.catalyst_stock_relation.linked_at IS '首次真实关系登记时刻';
COMMENT ON COLUMN stock.catalyst_stock_relation.updated_at IS '当前关系最后修订时刻';

CREATE TABLE stock.limit_catalyst_assessment (
    limit_event_id bigint NOT NULL REFERENCES stock.limit_research_event(limit_event_id) ON DELETE CASCADE,
    research_date date NOT NULL,
    analysis_cutoff timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    market_session date,
    review_status text NOT NULL CHECK (review_status IN ('PENDING', 'PARTIAL', 'FAILED', 'SHARED_REVIEW', 'NO_FINDING', 'REVIEWED')),
    attribution_grade text NOT NULL,
    temporal_relation text NOT NULL,
    discovery_relation text NOT NULL,
    summary text NOT NULL,
    counterpoints text,
    next_check_at timestamptz,
    next_check_session date,
    next_check_condition text,
    PRIMARY KEY (limit_event_id, research_date),
    CHECK (accepted_at >= analysis_cutoff)
);
COMMENT ON TABLE stock.limit_catalyst_assessment IS '独立涨停样本的真实研究日归因';
COMMENT ON COLUMN stock.limit_catalyst_assessment.limit_event_id IS '独立T0样本键';
COMMENT ON COLUMN stock.limit_catalyst_assessment.research_date IS '真实研究自然日';
COMMENT ON COLUMN stock.limit_catalyst_assessment.analysis_cutoff IS '研究信息截止时钟';
COMMENT ON COLUMN stock.limit_catalyst_assessment.accepted_at IS '应用接受时钟';
COMMENT ON COLUMN stock.limit_catalyst_assessment.market_session IS '真实行情锚，无就绪行情时NULL';
COMMENT ON COLUMN stock.limit_catalyst_assessment.review_status IS '真实核查处置状态';
COMMENT ON COLUMN stock.limit_catalyst_assessment.attribution_grade IS '归因证据等级';
COMMENT ON COLUMN stock.limit_catalyst_assessment.temporal_relation IS '事实公开时间相对样本出生的关系';
COMMENT ON COLUMN stock.limit_catalyst_assessment.discovery_relation IS '系统真实发现时间相对出生的关系';
COMMENT ON COLUMN stock.limit_catalyst_assessment.summary IS '归因研究摘要';
COMMENT ON COLUMN stock.limit_catalyst_assessment.counterpoints IS '竞争解释或反证';
COMMENT ON COLUMN stock.limit_catalyst_assessment.next_check_at IS '下一实际时间触发点，未设为NULL';
COMMENT ON COLUMN stock.limit_catalyst_assessment.next_check_session IS '下次官方会话触发点，未设为NULL';
COMMENT ON COLUMN stock.limit_catalyst_assessment.next_check_condition IS '事实条件触发点，未设为NULL';

CREATE TABLE stock.limit_catalyst_link (
    limit_event_id bigint NOT NULL,
    research_date date NOT NULL,
    catalyst_event_id bigint NOT NULL,
    evidence_id bigint NOT NULL,
    role text NOT NULL CHECK (role IN ('SUPPORT', 'COUNTER', 'CONTEXT')),
    PRIMARY KEY (limit_event_id, research_date, catalyst_event_id, evidence_id, role),
    FOREIGN KEY (limit_event_id, research_date) REFERENCES stock.limit_catalyst_assessment(limit_event_id, research_date) ON DELETE CASCADE,
    FOREIGN KEY (catalyst_event_id, evidence_id) REFERENCES stock.catalyst_evidence(catalyst_event_id, evidence_id)
);
COMMENT ON TABLE stock.limit_catalyst_link IS '涨停归因与事实证据的三方关联';
COMMENT ON COLUMN stock.limit_catalyst_link.limit_event_id IS '归属独立涨停样本';
COMMENT ON COLUMN stock.limit_catalyst_link.research_date IS '所属实际归因研究自然日';
COMMENT ON COLUMN stock.limit_catalyst_link.catalyst_event_id IS '关系支持或质疑的事件';
COMMENT ON COLUMN stock.limit_catalyst_link.evidence_id IS '归属于该事件的原文证据';
COMMENT ON COLUMN stock.limit_catalyst_link.role IS '证据在本条归因中的作用';

CREATE INDEX catalyst_event_accepted_idx ON stock.catalyst_event (accepted_at, catalyst_event_id);
CREATE INDEX catalyst_stock_relation_symbol_idx ON stock.catalyst_stock_relation (source_symbol, catalyst_event_id);
CREATE INDEX limit_catalyst_link_event_idx ON stock.limit_catalyst_link (catalyst_event_id, evidence_id);

CREATE TABLE stock.catalyst_board_relation (
    theme_id bigint NOT NULL REFERENCES stock.catalyst_theme(theme_id),
    board_kind text NOT NULL CHECK (board_kind IN ('INDUSTRY', 'CONCEPT')),
    board_native_id text NOT NULL,
    board_name text NOT NULL,
    catalyst_event_id bigint NOT NULL,
    evidence_id bigint NOT NULL,
    mechanism text NOT NULL,
    linked_at timestamptz NOT NULL,
    PRIMARY KEY (theme_id, board_kind, board_native_id),
    FOREIGN KEY (catalyst_event_id, evidence_id)
        REFERENCES stock.catalyst_evidence(catalyst_event_id, evidence_id)
);
COMMENT ON TABLE stock.catalyst_board_relation IS '共享主题与现役TDX板块的候选研究关系，不保存板块成员';
COMMENT ON COLUMN stock.catalyst_board_relation.theme_id IS '真实共享主题键';
COMMENT ON COLUMN stock.catalyst_board_relation.board_kind IS '现役行业INDUSTRY或概念CONCEPT';
COMMENT ON COLUMN stock.catalyst_board_relation.board_native_id IS '已在TDX目录核对的原生板块键';
COMMENT ON COLUMN stock.catalyst_board_relation.board_name IS '关系登记时实际可见的目录名称';
COMMENT ON COLUMN stock.catalyst_board_relation.catalyst_event_id IS '真实关联事件';
COMMENT ON COLUMN stock.catalyst_board_relation.evidence_id IS '归属于实际事件的原文证据';
COMMENT ON COLUMN stock.catalyst_board_relation.mechanism IS '待核的板块传导机制';
COMMENT ON COLUMN stock.catalyst_board_relation.linked_at IS '当前关系实际登记时钟，历史视角据此筛选';

CREATE TABLE stock.catalyst_source_coverage (
    coverage_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_domain text NOT NULL CHECK (source_domain IN ('POLICY', 'INDUSTRY', 'COMPANY_DISCLOSURE', 'OVERSEAS')),
    scope_kind text NOT NULL CHECK (scope_kind IN ('MARKET', 'THEME', 'STOCK')),
    scope_key text NOT NULL,
    requested_from date NOT NULL,
    requested_through date NOT NULL,
    completed_through date,
    coverage_status text NOT NULL CHECK (coverage_status IN ('PARTIAL', 'FAILED', 'COMPLETE')),
    failure_reason text,
    accepted_at timestamptz NOT NULL,
    UNIQUE (source_domain, scope_kind, scope_key, requested_from, requested_through),
    CHECK (requested_from <= requested_through),
    CHECK (completed_through BETWEEN requested_from AND requested_through),
    CHECK (coverage_status <> 'COMPLETE' OR completed_through IS NOT NULL AND completed_through = requested_through)
);
COMMENT ON TABLE stock.catalyst_source_coverage IS '已实际提交的分域检索覆盖';
COMMENT ON COLUMN stock.catalyst_source_coverage.coverage_id IS '覆盖数字标识';
COMMENT ON COLUMN stock.catalyst_source_coverage.source_domain IS '检索来源域';
COMMENT ON COLUMN stock.catalyst_source_coverage.scope_kind IS '真实检索对象类别';
COMMENT ON COLUMN stock.catalyst_source_coverage.scope_key IS '市场、已存在主题或真实来源证券键';
COMMENT ON COLUMN stock.catalyst_source_coverage.requested_from IS '请求信息窗口的自然日起点';
COMMENT ON COLUMN stock.catalyst_source_coverage.requested_through IS '请求信息窗口的自然日终点';
COMMENT ON COLUMN stock.catalyst_source_coverage.completed_through IS '可信证据证明的连续完成终点，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.coverage_status IS '分域与范围内的实际覆盖状态';
COMMENT ON COLUMN stock.catalyst_source_coverage.failure_reason IS '缺证或失败原因，无则NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.accepted_at IS '应用接受覆盖记录的真实时钟';

CREATE TABLE stock.catalyst_theme_day (
    theme_id bigint NOT NULL REFERENCES stock.catalyst_theme(theme_id),
    research_date date NOT NULL,
    analysis_cutoff timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    market_session date,
    state text NOT NULL,
    change_kind text NOT NULL,
    mechanism text NOT NULL,
    assessment text NOT NULL,
    counterpoints text,
    expectation_status text NOT NULL,
    expectation_summary text,
    next_check_at timestamptz,
    next_check_session date,
    next_check_condition text,
    coverage_status text NOT NULL CHECK (coverage_status IN ('PARTIAL', 'FAILED', 'COMPLETE')),
    PRIMARY KEY (theme_id, research_date),
    CHECK (accepted_at >= analysis_cutoff)
);
COMMENT ON TABLE stock.catalyst_theme_day IS '主题实际研究日报';
COMMENT ON COLUMN stock.catalyst_theme_day.theme_id IS '主题业务数字键';
COMMENT ON COLUMN stock.catalyst_theme_day.research_date IS '实际研究自然日';
COMMENT ON COLUMN stock.catalyst_theme_day.analysis_cutoff IS '截至的真实信息时刻';
COMMENT ON COLUMN stock.catalyst_theme_day.accepted_at IS '应用接受研究结果时刻';
COMMENT ON COLUMN stock.catalyst_theme_day.market_session IS '已就绪行情锚，无则NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.state IS '主题当前研究状态';
COMMENT ON COLUMN stock.catalyst_theme_day.change_kind IS '实际变化类型';
COMMENT ON COLUMN stock.catalyst_theme_day.mechanism IS '产业链传导解释';
COMMENT ON COLUMN stock.catalyst_theme_day.assessment IS '当日主题评估';
COMMENT ON COLUMN stock.catalyst_theme_day.counterpoints IS '反证和竞争解释，无记录为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.expectation_status IS '预期差可比状态';
COMMENT ON COLUMN stock.catalyst_theme_day.expectation_summary IS '具来源基础的预期判断，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_at IS '实际时间复查点，未设为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_session IS '实际市场会话复查点，未设为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_condition IS '需要验证的事实条件，未设为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.coverage_status IS '可证分域检索保障状态';
