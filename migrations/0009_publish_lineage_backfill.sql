-- 前向修正 0007 的发布谱系回填。原迁移保持已执行字节。
-- 对可确认仍停留在旧回填的当前快照引用重新分流，同时补齐尚未分类的记录。
-- 历史快照引用与 0007 之后的显式发布记录保持原有谱系。
WITH baseline AS (
    SELECT m.applied_at, a.snapshot_seq, a.latest_trade_date, a.published_at
    FROM stock.schema_migrations AS m
    LEFT JOIN stock.active_snapshot AS a ON a.singleton_id = 1
    WHERE m.filename IN ('0007_publish_pending_recompute.sql', '0007_pro_v2_publish_pending_recompute.sql')
), classification AS (
    SELECT w.trade_date, w.wave_code, w.source_name, b.snapshot_seq,
           COALESCE(
               b.snapshot_seq IS NOT NULL
               AND w.trade_date <= b.latest_trade_date
               AND w.observed_at <= b.published_at
               AND w.updated_at <= b.published_at,
               FALSE
           ) AS proven
    FROM stock.wave_source_status AS w
    CROSS JOIN baseline AS b
    WHERE w.status IN ('READY', 'LEGALLY_EMPTY')
      AND NOT w.pending_publish
      AND (
          w.published_snapshot_seq IS NULL
          OR (w.published_snapshot_seq = b.snapshot_seq AND w.updated_at <= b.applied_at)
      )
)
UPDATE stock.wave_source_status AS w
SET published_snapshot_seq = CASE WHEN c.proven THEN c.snapshot_seq ELSE NULL END,
    pending_publish = NOT c.proven
FROM classification AS c
WHERE (w.trade_date, w.wave_code, w.source_name) = (c.trade_date, c.wave_code, c.source_name)
  AND (w.published_snapshot_seq, w.pending_publish)
      IS DISTINCT FROM (CASE WHEN c.proven THEN c.snapshot_seq ELSE NULL END, NOT c.proven);
