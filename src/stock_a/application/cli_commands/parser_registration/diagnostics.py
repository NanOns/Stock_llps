"""Stock A CLI命令按实际子域注册。"""

from __future__ import annotations

from stock_a.storage.postgres.binding import (
    BindingCommittedConfigError,
    BindingRefused,
    apply_stock_migration,
    registered_migration_ids,
    registered_task_scopes,
)


def register_commands(commands):
    doctor = commands.add_parser("doctor", help="诊断本地配置、包身份和声明能力")
    doctor.add_argument(
        "--config", help="仅接受唯一登记配置runtime.defaults.json的绝对路径"
    )
    pg = commands.add_parser(
        "pg-identity", help="以只读事务核验stock_a登录、固定数据库/schema及项目迁移身份"
    )
    pg.add_argument(
        "--timeout-seconds",
        type=float,
        default=5.0,
        help="连接与每条查询的秒数上限，默认5秒，最大30秒",
    )
    bind = commands.add_parser(
        "pg-bind", help="在明确任务范围内以stock_a账号应用指定集中迁移"
    )
    bind.add_argument(
        "--task-scope",
        required=True,
        choices=registered_task_scopes(),
        help="必填：已批准且受限的PG任务范围",
    )
    bind.add_argument(
        "--migration-id",
        required=True,
        type=int,
        choices=registered_migration_ids(),
        help="必填：任务范围对应的已登记迁移ID；范围与ID配对由数据库绑定层再次核验",
    )
    bind.add_argument(
        "--timeout-seconds",
        type=float,
        default=600.0,
        help="集中迁移事务总耗时上限，默认600秒；普通迁移最大900秒，R06大表迁移22最大14400秒",
    )

    completeness = commands.add_parser(
        "pg-calibrate-completeness",
        help="在唯一任务写者边界内按现有证据校准完整度",
    )
    completeness.add_argument("--cutoff", required=True, help="已授权研究截止交易日")
    completeness.add_argument(
        "--session", required=True, action="append", help="本次核验的业务日，可多次指定"
    )
    completeness.add_argument(
        "--source-domain", action="append", help="限定来源域，省略时核验六域"
    )
    completeness.add_argument(
        "--module", action="append", help="限定派生能力，省略时核对全部现役能力"
    )

    maintain = commands.add_parser(
        "pg-maintain",
        help="空闲窗口自动清理 PG 死元组与索引/TOAST 膨胀（含活跃任务安全跳过）",
    )
    maintain.add_argument(
        "--dry-run",
        action="store_true",
        help="仅评估各表膨胀状态与拟执行动作，不实际执行 VACUUM",
    )
    maintain.add_argument(
        "--force-full",
        action="store_true",
        help="强制对全部超过最小体积阈值的表执行 VACUUM (FULL, ANALYZE)",
    )
    maintain.add_argument(
        "--timeout-seconds",
        type=float,
        default=1800.0,
        help="单条维护语句秒数上限，默认1800秒，最大7200秒",
    )
