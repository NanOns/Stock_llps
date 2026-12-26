-- Stock A (stock_a) 前向迁移 0011：统一表与列中文注释为正式版表述（去除 V2 过渡命名）
COMMENT ON TABLE stock.wave_watermark IS 'Stock A 逐日五波段就绪水印表，记录每个交易日各波段完成状态与覆盖度，严禁以全局最新日冒充历史日状态。';
COMMENT ON TABLE stock.active_snapshot IS 'Stock A 当前活跃不可变快照单行指针表，由 pg_advisory_lock 串行发布事务原子切换。';
COMMENT ON TABLE stock.backfill_checkpoint IS 'Stock A 全量历史回补与 Wave 4 定向采集断点续传检查点表，记录 _inbox 落盘路径、合桶状态与单股已采指纹。';
COMMENT ON TABLE stock.job_runs IS 'Stock A 采集、计算、快照发布与 GC 任务运行审计日志表。';
COMMENT ON TABLE stock.user_watchlist IS 'Stock A 用户自选股分组配置表，支持手工维护与轻量个人资产包恢复。';
COMMENT ON TABLE stock.watch_pool IS 'Stock A 观察池持续监控主表，维护正交双状态轴（watch_status 与 d2_state/alert_flags）并冻结入池基准价与理由。';
COMMENT ON TABLE stock.watch_daily_track IS 'Stock A 观察池每日盘后跟踪明细表，按官方交易日历计算持有日数与静态后复权收益回撤。';
COMMENT ON TABLE stock.snapshot_leases IS 'Stock A 跨进程不可变快照读租约表，使用 lease_token UUID 防止 Windows PID 复用导致误删在用快照。';
COMMENT ON TABLE stock.schema_migrations IS 'Stock A 前向迁移应用记录表，用于防止重复执行或追改已应用迁移脚本。';
COMMENT ON COLUMN stock.schema_migrations.filename IS '已应用的迁移 SQL 文件名（如 0001_init.sql）。';
COMMENT ON TABLE stock.wave_source_status IS 'Stock A 逐日逐源就绪与缺口追踪表，支撑行情、指数、龙虎榜、两融、大宗等单源某交易日缺失独立补齐。';
COMMENT ON TABLE stock.watch_notes IS 'Stock A 观察池日期化复盘笔记表，支持按查看交易日截断展示。';
COMMENT ON TABLE stock.factor_experiments IS 'Stock A 因子与策略试验账本表，完整记录成功与失败试验以防幸存者偏差。';
