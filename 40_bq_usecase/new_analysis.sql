-- ============================================================================
-- 阶段 5 — 新 use case 直接落在 BigQuery
--   演示：原始/CDC 数据留在 Iceberg 湖仓（免搬迁，BQ 直接读），
--         新的 DW 聚合与分析计算落在 BigQuery。
--   前置：Job A 已把 rednote_ods.note_interactions_cdc（Iceberg）挂到 BQ；
--         批量已把 rednote_ods.dim_note（Iceberg）关联到 BQ。
--   执行：bq query --location=us-central1 --use_legacy_sql=false < new_analysis.sql
-- ============================================================================

-- 1) CDC changelog → 「当前态」视图（按主键取最新、过滤删除）——直接在 BQ 读湖仓 Iceberg 表
CREATE OR REPLACE VIEW `binggang-lab.rednote_dw.v_note_interactions_current` AS
SELECT * EXCEPT(rn, op_type, is_deleted, source_ts)
FROM (
  SELECT *, ROW_NUMBER() OVER (
             PARTITION BY interaction_id
             ORDER BY source_ts DESC) AS rn
  FROM `binggang-lab.rednote_ods.note_interactions_cdc`
)
WHERE rn = 1 AND is_deleted = FALSE;

-- 2) DW 聚合 → BQ 原生表（新计算落在 BQ；join 湖仓维表 dim_note）
CREATE OR REPLACE TABLE `binggang-lab.rednote_dw.note_daily_metrics` AS
SELECT
  SUBSTR(f.created_at, 1, 10)                            AS dt,
  f.note_id                                              AS note_id,
  COALESCE(d.category, 'unknown')                        AS category,
  COUNT(*)                                               AS interactions,
  COUNTIF(f.action_type='like')                          AS likes,
  COUNTIF(f.action_type='comment')                       AS comments,
  COUNTIF(f.action_type='collect')                       AS collects,
  COUNTIF(f.action_type='share')                         AS shares,
  COUNT(DISTINCT f.user_id)                              AS uniq_users
FROM `binggang-lab.rednote_dw.v_note_interactions_current` f
LEFT JOIN `binggang-lab.rednote_ods.dim_note` d ON f.note_id = d.note_id
GROUP BY 1, 2, 3;

-- 3) 新建「运营目标」BQ 原生表（新数据只产生在 BQ）
CREATE TABLE IF NOT EXISTS `binggang-lab.rednote_dw.note_targets` (
  category STRING, daily_interaction_target INT64
);
MERGE `binggang-lab.rednote_dw.note_targets` T
USING (SELECT category, target FROM UNNEST([
    STRUCT('美妆' AS category, 5000 AS target), STRUCT('穿搭', 4000),
    STRUCT('美食', 4500), STRUCT('旅行', 3000), STRUCT('数码', 3500),
    STRUCT('健身', 2000), STRUCT('家居', 3000), STRUCT('母婴', 2500),
    STRUCT('读书', 2000), STRUCT('摄影', 2500)])) S
ON T.category = S.category
WHEN NOT MATCHED THEN INSERT (category, daily_interaction_target) VALUES (S.category, S.target);

-- 4) 湖仓 DW × BQ 原生目标表 —— 达成率分析（新计算落在 BQ）
SELECT
  m.category,
  SUM(m.interactions)                                        AS interactions,
  SUM(m.uniq_users)                                          AS uniq_users,
  ANY_VALUE(t.daily_interaction_target)                      AS target,
  ROUND(SUM(m.interactions)/NULLIF(ANY_VALUE(t.daily_interaction_target),0), 2) AS attainment
FROM `binggang-lab.rednote_dw.note_daily_metrics` m
LEFT JOIN `binggang-lab.rednote_dw.note_targets` t ON m.category = t.category
GROUP BY m.category
ORDER BY interactions DESC;
