-- 持久化核验实际用到的来源范围，以便计划不猜测捕获、不将晚输入用于早截止。
ALTER TABLE stock.source_session_completeness
    ADD COLUMN scope_capture_id bigint REFERENCES stock.source_captures(capture_id) ON DELETE CASCADE,
    ADD COLUMN input_through_session date,
    ADD CONSTRAINT source_completeness_input_through_chk CHECK (
        input_through_session IS NULL OR input_through_session >= session_date
    );

COMMENT ON COLUMN stock.source_session_completeness.scope_capture_id IS
    '完整度核验实际采用的BaoStock来源范围捕获ID。价格域引用全范围请求名册，逐日名录和基本资料引用已读回响应；空值表示尚无可复用的捕获身份。';
COMMENT ON COLUMN stock.source_session_completeness.input_through_session IS
    '核验使用的真实输入所覆盖的最晚官方会话，单位为交易日；适用于RAW/QFQ计划截止核对，空值表示无已核验覆盖或本域不适用。';

-- 原记录无真实范围绑定，留待按当前输入核验。
UPDATE stock.source_session_completeness
SET completeness_status='INCOMPLETE',
    invalidated_reason='CURRENT_INPUT_SCOPE_UNVERIFIED',
    exdiv_check_status=CASE WHEN source_domain='BAOSTOCK_QFQ' THEN 'PENDING'
                            ELSE exdiv_check_status END
WHERE source_domain IN ('BAOSTOCK_RAW','BAOSTOCK_QFQ','BAOSTOCK_UNIVERSE','BAOSTOCK_STOCK_BASIC');

ALTER TABLE stock.module_session_completeness
    ADD COLUMN verified_research_cutoff date,
    ADD CONSTRAINT module_verified_research_cutoff_chk CHECK (
        verified_research_cutoff IS NULL
        OR (due_cutoff_session IS NOT NULL AND verified_research_cutoff >= due_cutoff_session)
    );
COMMENT ON COLUMN stock.module_session_completeness.verified_research_cutoff IS
    '核验到期事实时采用的研究输入截止交易日。与最大真实到期水位分离，空值表示未核验该输入范围。';
