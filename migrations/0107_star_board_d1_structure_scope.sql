-- 前向迁移 0107：将科创板（STAR_BOARD）纳入正式研究范围，放宽
-- stock.source_d1_structure_day_facts 的板别 CHECK 约束，使沪深主板、创业板与科创板
-- 均可在 D1 结构日事实表中正常落库（北交所仍排除在正式研究池外）。

ALTER TABLE stock.source_d1_structure_day_facts
    DROP CONSTRAINT IF EXISTS source_d1_structure_day_facts_baostock_board_check;

ALTER TABLE stock.source_d1_structure_day_facts
    ADD CONSTRAINT source_d1_structure_day_facts_baostock_board_check
    CHECK (board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD'));

COMMENT ON CONSTRAINT source_d1_structure_day_facts_baostock_board_check
    ON stock.source_d1_structure_day_facts IS
    '正式研究范围板别约束：允许沪深主板（MAIN_BOARD）、创业板（GEM）与科创板（STAR_BOARD）落库D1结构日事实，排除北交所与非股票。';
