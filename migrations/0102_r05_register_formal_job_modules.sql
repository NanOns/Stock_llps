-- R05 第二轮前向迁移：把现役正式研究模块登记为DataJob合法任务模块。

ALTER TABLE stock.data_jobs
    DROP CONSTRAINT data_jobs_selected_modules_check;

ALTER TABLE stock.data_jobs
    ADD CONSTRAINT data_jobs_selected_modules_check
    CHECK (
        selected_modules <@ ARRAY[
            'BAOSTOCK_PRICES',
            'BAOSTOCK_UNIVERSE',
            'BAOSTOCK_MARKET_INDICES',
            'TDX_SECTOR_MEMBERS',
            'CORE_PROFILE',
            'CROSS_SECTION',
            'PRICE_LIMITS',
            'LIMIT_UP_LADDER',
            'MARKET_BREADTH',
            'MARKET_PARTICIPATION',
            'MARKET_INDICES_ENV',
            'D0',
            'D1',
            'FOCUS_FORMAL',
            'SECTOR_PULSE',
            'SECTOR_TRANSITION',
            'SECTOR_FOLLOWUP',
            'R03_SECTOR_NATIVE',
            'R03_SECTOR_ROTATION',
            'R03_SECTOR_OVERLAP',
            'R03_SECTOR_LOO',
            'D2_LIFECYCLE',
            'FORWARD_PATH',
            'COHORT_STATS',
            'FEP_BASELINE',
            'OBSERVATION_SEGMENTS',
            'FORMAL_FOCUS',
            'FORMAL_COHORT',
            'FORMAL_BENCHMARK_M5',
            'FORMAL_STRUCTURE_EVENTS'
        ]::text[]
    );

COMMENT ON CONSTRAINT data_jobs_selected_modules_check
    ON stock.data_jobs IS
    'DataJob允许的源、基础、R04与R05正式研究模块代码集合；模块仍须由应用层显式登记并按实际依赖执行。';
