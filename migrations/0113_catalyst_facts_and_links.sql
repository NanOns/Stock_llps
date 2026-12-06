CREATE TABLE stock.catalyst_event (
    catalyst_event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    title text NOT NULL,
    subject text NOT NULL,
    event_type text NOT NULL,
    action text NOT NULL,
    object_text text NOT NULL,
    source_domain text NOT NULL CHECK (source_domain IN ('POLICY', 'INDUSTRY', 'COMPANY_DISCLOSURE', 'OVERSEAS')),
    source_native_key text,
    occurred_date date,
    occurred_at timestamptz,
    published_at timestamptz,
    published_date date,
    first_seen_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    fact_summary text NOT NULL,
    verification_status text NOT NULL CHECK (verification_status IN ('UNVERIFIED', 'PARTIAL', 'VERIFIED', 'DISPUTED')),
    verification_at timestamptz,
    related_event_id bigint REFERENCES stock.catalyst_event(catalyst_event_id),
    relation_type text CHECK (relation_type IN ('REVISION', 'PROGRESS', 'COUNTER')),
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
COMMENT ON COLUMN stock.catalyst_event.source_native_key IS '来源公告编号或可核的等效稳定键，缺原生编号时为NULL，编号可对应多项独立事实';
COMMENT ON COLUMN stock.catalyst_event.occurred_date IS '公开材料所述事实发生日，缺证为NULL，与公开日分开';
COMMENT ON COLUMN stock.catalyst_event.occurred_at IS '公开材料所述精确发生时刻，只有日期精度或缺证时为NULL';
COMMENT ON COLUMN stock.catalyst_event.published_at IS '确切公开时刻，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_event.published_date IS '仅日期精度的公开日，未知为NULL';
COMMENT ON COLUMN stock.catalyst_event.first_seen_at IS '本应用首次收到的真实时钟';
COMMENT ON COLUMN stock.catalyst_event.accepted_at IS '本应用接受写入时钟';
COMMENT ON COLUMN stock.catalyst_event.fact_summary IS '源事实的简要陈述';
COMMENT ON COLUMN stock.catalyst_event.verification_status IS '事实核证状态';
COMMENT ON COLUMN stock.catalyst_event.verification_at IS '应用最近核证事实状态的时钟，未核时为NULL';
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
    access_attested_at timestamptz,
    first_seen_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    access_status text NOT NULL CHECK (access_status IN ('UNVERIFIED', 'ACCESSED', 'INACCESSIBLE')),
    supports_fact text NOT NULL,
    stance text NOT NULL CHECK (stance IN ('SUPPORT', 'COUNTER', 'CONTEXT')),
    UNIQUE (catalyst_event_id, normalized_url),
    UNIQUE (catalyst_event_id, evidence_id),
    CHECK (access_status <> 'ACCESSED' OR
        (retrieved_at IS NOT NULL AND access_attested_at IS NOT NULL AND retrieved_at <= access_attested_at)),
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
COMMENT ON COLUMN stock.catalyst_evidence.access_attested_at IS '应用收到并核对真实原文回执的时钟，历史可见性以此为准';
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
    listing_start date NOT NULL,
    relation_kind text NOT NULL CHECK (relation_kind IN ('DIRECT', 'INDIRECT', 'CONCEPT', 'UNKNOWN')),
    direction text NOT NULL CHECK (direction IN ('POSITIVE', 'NEGATIVE', 'MIXED', 'UNKNOWN')),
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
COMMENT ON COLUMN stock.catalyst_stock_relation.listing_start IS '关联事实发生时的已证上市段起点，防止代码复用串联不同主体';
COMMENT ON COLUMN stock.catalyst_stock_relation.relation_kind IS '传导关系类别';
COMMENT ON COLUMN stock.catalyst_stock_relation.direction IS '传导方向或未知';
COMMENT ON COLUMN stock.catalyst_stock_relation.mechanism IS '公司暴露与传导机制';
COMMENT ON COLUMN stock.catalyst_stock_relation.evidence_id IS '归属于事件的关系证据';
COMMENT ON COLUMN stock.catalyst_stock_relation.confidence IS '公司关系置信等级，独立于来源品质';
COMMENT ON COLUMN stock.catalyst_stock_relation.linked_at IS '首次真实关系登记时刻';
COMMENT ON COLUMN stock.catalyst_stock_relation.updated_at IS '当前关系最后修订时刻';

CREATE TABLE stock.catalyst_stock_day (
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    research_date date NOT NULL,
    market_session date,
    analysis_cutoff timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL CHECK (accepted_at >= analysis_cutoff),
    summary text NOT NULL,
    hypotheses jsonb CHECK (jsonb_typeof(hypotheses) = 'array'),
    risk_summary text,
    review_status text NOT NULL CHECK (review_status IN ('PARTIAL', 'REVIEWED', 'NO_FINDING')),
    PRIMARY KEY (source_symbol, listing_start, research_date),
    CHECK (listing_start <= research_date AND (market_session IS NULL OR market_session <= research_date))
);
COMMENT ON TABLE stock.catalyst_stock_day IS '同一上市段同一实际研究自然日的公司分析，供多个T0共用';
COMMENT ON COLUMN stock.catalyst_stock_day.source_symbol IS '公司分析对应的规范来源证券代码';
COMMENT ON COLUMN stock.catalyst_stock_day.listing_start IS '已核证的上市段起点';
COMMENT ON COLUMN stock.catalyst_stock_day.research_date IS '北京时间实际研究自然日';
COMMENT ON COLUMN stock.catalyst_stock_day.market_session IS '实际行情锚，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_stock_day.analysis_cutoff IS '本应用取得公司研究输入的截止时钟';
COMMENT ON COLUMN stock.catalyst_stock_day.accepted_at IS '应用真实接受时钟';
COMMENT ON COLUMN stock.catalyst_stock_day.summary IS '公司业务、财务及公开事实解释';
COMMENT ON COLUMN stock.catalyst_stock_day.hypotheses IS '有界竞争解释及公司关联证据，未提供为NULL';
COMMENT ON COLUMN stock.catalyst_stock_day.risk_summary IS '已关注的风险及反证，NULL表示未提供';
COMMENT ON COLUMN stock.catalyst_stock_day.review_status IS '实际核查处置状态，缺可信覆盖保持PARTIAL';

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
    hypotheses jsonb CHECK (jsonb_typeof(hypotheses) = 'array'),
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
COMMENT ON COLUMN stock.limit_catalyst_assessment.hypotheses IS '限量的竞争解释、支持和反证引用，NULL表示未提供';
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
    listing_start date,
    requested_from date NOT NULL,
    requested_through date NOT NULL,
    completed_through date,
    completed_at timestamptz,
    query_scope text,
    query_count integer CHECK (query_count > 0),
    result_count integer CHECK (result_count >= 0),
    coverage_status text NOT NULL CHECK (coverage_status IN ('PARTIAL', 'FAILED', 'COMPLETE')),
    failure_reason text,
    accepted_at timestamptz NOT NULL,
    UNIQUE (source_domain, scope_kind, scope_key, requested_from, requested_through),
    CHECK (requested_from <= requested_through),
    CHECK ((scope_kind = 'STOCK') = (listing_start IS NOT NULL)),
    CHECK (completed_through BETWEEN requested_from AND requested_through),
    CHECK (completed_at IS NULL OR completed_at <= accepted_at),
    CHECK ((completed_at IS NOT NULL) = (completed_through IS NOT NULL AND query_scope IS NOT NULL AND query_count IS NOT NULL AND result_count IS NOT NULL)),
    CHECK (coverage_status <> 'COMPLETE' OR completed_through IS NOT NULL AND completed_through = requested_through)
);
COMMENT ON TABLE stock.catalyst_source_coverage IS '已实际提交的分域检索覆盖';
COMMENT ON COLUMN stock.catalyst_source_coverage.coverage_id IS '覆盖数字标识';
COMMENT ON COLUMN stock.catalyst_source_coverage.source_domain IS '检索来源域';
COMMENT ON COLUMN stock.catalyst_source_coverage.scope_kind IS '真实检索对象类别';
COMMENT ON COLUMN stock.catalyst_source_coverage.scope_key IS '市场、已存在主题或真实来源证券键';
COMMENT ON COLUMN stock.catalyst_source_coverage.listing_start IS '证券检索窗口对应的已证上市段，市场与主题范围为NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.requested_from IS '请求信息窗口的自然日起点';
COMMENT ON COLUMN stock.catalyst_source_coverage.requested_through IS '请求信息窗口的自然日终点';
COMMENT ON COLUMN stock.catalyst_source_coverage.completed_through IS '可信证据证明的连续完成终点，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.completed_at IS '可信检索适配器的完成时钟，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.query_scope IS '实际检索对象和范围摘要，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.query_count IS '有回执的真实检索请求数，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.result_count IS '可核去重结果键数，合法零与缺证NULL分开';
COMMENT ON COLUMN stock.catalyst_source_coverage.coverage_status IS '分域与范围内的实际覆盖状态';
COMMENT ON COLUMN stock.catalyst_source_coverage.failure_reason IS '缺证或失败原因，无则NULL';
COMMENT ON COLUMN stock.catalyst_source_coverage.accepted_at IS '应用接受覆盖记录的真实时钟';
ALTER TABLE stock.limit_catalyst_assessment
    ADD COLUMN company_coverage_id bigint REFERENCES stock.catalyst_source_coverage(coverage_id),
    ADD CHECK (review_status NOT IN ('NO_FINDING', 'REVIEWED', 'SHARED_REVIEW') OR company_coverage_id IS NOT NULL);
COMMENT ON COLUMN stock.limit_catalyst_assessment.company_coverage_id IS '支持已处置结论的核证公司披露范围，待查状态为NULL';
ALTER TABLE stock.catalyst_stock_day
    ADD COLUMN company_coverage_id bigint REFERENCES stock.catalyst_source_coverage(coverage_id),
    ADD CHECK (review_status = 'PARTIAL' OR company_coverage_id IS NOT NULL);
COMMENT ON COLUMN stock.catalyst_stock_day.company_coverage_id IS '该上市段已处置公司研究的实际披露覆盖记录，缺证为NULL';

CREATE TABLE stock.catalyst_expectation_baseline (
    expectation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    catalyst_event_id bigint NOT NULL,
    evidence_id bigint NOT NULL,
    source_symbol text NOT NULL,
    listing_start date NOT NULL,
    metric_code text NOT NULL,
    period_start date NOT NULL,
    period_end date NOT NULL CHECK (period_end >= period_start),
    unit text NOT NULL,
    accounting_basis text NOT NULL,
    consolidation_scope text NOT NULL,
    baseline_kind text NOT NULL CHECK (baseline_kind IN ('KNOWN_CONSENSUS', 'PUBLIC_GUIDANCE', 'FORMAL_TARGET')),
    low_value stock.finite_numeric NOT NULL,
    high_value stock.finite_numeric NOT NULL CHECK (high_value >= low_value),
    published_at timestamptz NOT NULL,
    available_at timestamptz NOT NULL CHECK (available_at >= published_at),
    UNIQUE (catalyst_event_id, source_symbol, listing_start, metric_code, period_start, period_end, baseline_kind, evidence_id),
    FOREIGN KEY (catalyst_event_id, evidence_id)
        REFERENCES stock.catalyst_evidence(catalyst_event_id, evidence_id)
);
COMMENT ON TABLE stock.catalyst_expectation_baseline IS '可信原文中明确给出的量化预期基准，单点上下界相等';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.expectation_id IS '量化预期基准数字键';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.catalyst_event_id IS '被比较的真实事件事实';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.evidence_id IS '归属于被比较事实的预期原文证据';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.source_symbol IS '预期所涉真实证券代码';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.listing_start IS '该预期的证券上市段起点';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.metric_code IS '实际值 Reader 能核对口径的规范指标代码';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.period_start IS '预期指标对应的期间起点';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.period_end IS '预期指标对应的期间终点';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.unit IS '规范数值单位，金额单位包含币种';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.accounting_basis IS '价格坐标或已证会计口径';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.consolidation_scope IS '报告合并范围或单一证券口径';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.baseline_kind IS '可核一致预期、公开指引或正式目标';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.low_value IS '同口径预期下界，单点时等于上界';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.high_value IS '同口径预期上界，单点时等于下界';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.published_at IS '可信公开时钟';
COMMENT ON COLUMN stock.catalyst_expectation_baseline.available_at IS '应用实际取得并核对原文证据的时钟';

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
    hypotheses jsonb CHECK (jsonb_typeof(hypotheses) = 'array'),
    expectation_status text NOT NULL CHECK (expectation_status IN ('UNKNOWN', 'QUALITATIVE_BASELINE', 'NOT_COMPARABLE')),
    expectation_summary text,
    expectation_event_id bigint,
    expectation_evidence_id bigint,
    quantitative_expectation_id bigint REFERENCES stock.catalyst_expectation_baseline(expectation_id),
    next_check_at timestamptz,
    next_check_session date,
    next_check_condition text,
    next_check_status text NOT NULL DEFAULT 'NONE'
      CHECK (next_check_status IN ('NONE', 'PENDING', 'OCCURRED_PENDING_REVIEW', 'CONFIRMED', 'REFUTED', 'EXPIRED')),
    next_check_event_id bigint REFERENCES stock.catalyst_event(catalyst_event_id),
    coverage_status text NOT NULL CHECK (coverage_status IN ('PARTIAL', 'FAILED', 'COMPLETE')),
    PRIMARY KEY (theme_id, research_date),
    CHECK (next_check_status NOT IN ('OCCURRED_PENDING_REVIEW', 'CONFIRMED', 'REFUTED') OR next_check_event_id IS NOT NULL),
    FOREIGN KEY (expectation_event_id, expectation_evidence_id)
        REFERENCES stock.catalyst_evidence(catalyst_event_id, evidence_id) MATCH FULL,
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
COMMENT ON COLUMN stock.catalyst_theme_day.hypotheses IS '限量的竞争解释、支持和反证引用，NULL表示未提供';
COMMENT ON COLUMN stock.catalyst_theme_day.expectation_status IS '预期差可比状态';
COMMENT ON COLUMN stock.catalyst_theme_day.expectation_summary IS '具来源基础的预期判断，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.expectation_event_id IS '定性预期所涉已登记主题事实，缺基准证据为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.expectation_evidence_id IS '定性预期的实际原文引用，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.quantitative_expectation_id IS '与主题事件相符的可信量化基准，缺证为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_at IS '实际时间复查点，未设为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_session IS '实际市场会话复查点，未设为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_condition IS '需要验证的事实条件，未设为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_status IS '验证节点状态，区分钟点待验证、已发生待复核、证实、证伪及失效';
COMMENT ON COLUMN stock.catalyst_theme_day.next_check_event_id IS '关联主题的实际触发或处置事件，没有相关事实为NULL';
COMMENT ON COLUMN stock.catalyst_theme_day.coverage_status IS '可证分域检索保障状态';
