-- ============================================================================
-- 阶段 2 — MySQL mock schema (Cloud SQL: test-ca)
-- 库: rednote  表: note_interactions (CDC 事实表) / dim_note (批量维表)
-- 执行方式见 10_mock_data/README 或 00_setup/03b_apply_schema.sh
-- ============================================================================

CREATE DATABASE IF NOT EXISTS rednote
  DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE rednote;

-- ---- CDC 事实表：宽行（content_payload 放大到 ~1KB 便于压吞吐量）----
CREATE TABLE IF NOT EXISTS note_interactions (
  interaction_id   BIGINT       NOT NULL AUTO_INCREMENT,
  user_id          BIGINT       NOT NULL,
  note_id          BIGINT       NOT NULL,
  action_type      VARCHAR(16)  NOT NULL,          -- view/like/comment/collect/share/follow
  region           VARCHAR(32)  NOT NULL,
  device           VARCHAR(32)  NOT NULL,
  content_payload  VARCHAR(1024) NOT NULL,         -- 评论文本/曝光上下文，用于放大行大小
  score            INT          NOT NULL DEFAULT 0,
  created_at       DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at       DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                                ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (interaction_id),
  KEY idx_note (note_id),
  KEY idx_updated (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---- 批量维表：Spark JDBC 全量读取 ----
CREATE TABLE IF NOT EXISTS dim_note (
  note_id     BIGINT       NOT NULL,
  author_id   BIGINT       NOT NULL,
  category    VARCHAR(32)  NOT NULL,               -- 美妆/穿搭/美食/旅行/数码/健身...
  title       VARCHAR(256) NOT NULL,
  tags        VARCHAR(256) NOT NULL,
  is_active   TINYINT      NOT NULL DEFAULT 1,
  created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (note_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
