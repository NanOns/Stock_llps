-- 为原生键、事实要素与精确发生时刻均齐全的公开事件建立数据库级部分唯一索引，
-- 与应用事务内查重形成双层幂等保护；同一公告文件内不同主体/动作/对象的独立事实仍可并存。
CREATE UNIQUE INDEX IF NOT EXISTS catalyst_event_native_fact_uq
    ON stock.catalyst_event (
        source_domain,
        source_native_key,
        subject,
        action,
        object_text,
        occurred_at
    )
    WHERE source_native_key IS NOT NULL
      AND occurred_at IS NOT NULL;

COMMENT ON INDEX stock.catalyst_event_native_fact_uq IS
    '共享公开事件原生键+事实要素+精确发生时刻数据库级部分唯一索引，用于防重复写入';
