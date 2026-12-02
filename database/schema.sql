-- Smart Helix: base schema (MySQL 8, utf8mb4).
-- Install order: schema.sql -> ml_schema.sql -> seed.sql
-- ML tables (similar_profiles, potential_partners, cluster_assignments)
-- live in ml_schema.sql and are owned by Team B.

CREATE DATABASE IF NOT EXISTS smart_helix
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE smart_helix;

CREATE TABLE IF NOT EXISTS sources (
  source_id  INT UNSIGNED NOT NULL AUTO_INCREMENT,
  name       VARCHAR(100) NOT NULL,
  source_url VARCHAR(500) NULL,
  PRIMARY KEY (source_id),
  UNIQUE KEY uq_sources_name (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS profiles (
  id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  source_id    INT UNSIGNED NOT NULL,
  external_id  VARCHAR(100) NOT NULL,
  name         VARCHAR(255) NOT NULL,
  type         ENUM('SME','Young Entrepreneur','Freelancer') NOT NULL,
  description  TEXT NULL,
  category     VARCHAR(100) NULL,
  location     VARCHAR(100) NULL,
  profile_url  VARCHAR(500) NULL,
  content_hash CHAR(64) NULL,
  updated_at   DATETIME NULL,
  created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_profiles_source_external (source_id, external_id),
  KEY idx_profiles_type (type),
  KEY idx_profiles_category (category),
  KEY idx_profiles_location (location),
  KEY idx_profiles_source (source_id),
  CONSTRAINT fk_profiles_source FOREIGN KEY (source_id)
    REFERENCES sources (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Canonical vocabulary. The role (skill / service / product / need)
-- comes from the link tables below, so a term can be several roles.
CREATE TABLE IF NOT EXISTS terms (
  term_id      INT UNSIGNED NOT NULL AUTO_INCREMENT,
  name         VARCHAR(150) NOT NULL,
  is_canonical TINYINT(1) NOT NULL DEFAULT 1,
  PRIMARY KEY (term_id),
  UNIQUE KEY uq_terms_name (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS profile_skills (
  profile_id BIGINT UNSIGNED NOT NULL,
  term_id    INT UNSIGNED NOT NULL,
  PRIMARY KEY (profile_id, term_id),
  KEY idx_profile_skills_term (term_id),
  CONSTRAINT fk_ps_profile FOREIGN KEY (profile_id) REFERENCES profiles (id) ON DELETE CASCADE,
  CONSTRAINT fk_ps_term    FOREIGN KEY (term_id)    REFERENCES terms (term_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS profile_services (
  profile_id BIGINT UNSIGNED NOT NULL,
  term_id    INT UNSIGNED NOT NULL,
  PRIMARY KEY (profile_id, term_id),
  KEY idx_profile_services_term (term_id),
  CONSTRAINT fk_psv_profile FOREIGN KEY (profile_id) REFERENCES profiles (id) ON DELETE CASCADE,
  CONSTRAINT fk_psv_term    FOREIGN KEY (term_id)    REFERENCES terms (term_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS profile_products (
  profile_id BIGINT UNSIGNED NOT NULL,
  term_id    INT UNSIGNED NOT NULL,
  PRIMARY KEY (profile_id, term_id),
  KEY idx_profile_products_term (term_id),
  CONSTRAINT fk_pp_profile FOREIGN KEY (profile_id) REFERENCES profiles (id) ON DELETE CASCADE,
  CONSTRAINT fk_pp_term    FOREIGN KEY (term_id)    REFERENCES terms (term_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS profile_needs (
  profile_id BIGINT UNSIGNED NOT NULL,
  term_id    INT UNSIGNED NOT NULL,
  PRIMARY KEY (profile_id, term_id),
  KEY idx_profile_needs_term (term_id),
  CONSTRAINT fk_pn_profile FOREIGN KEY (profile_id) REFERENCES profiles (id) ON DELETE CASCADE,
  CONSTRAINT fk_pn_term    FOREIGN KEY (term_id)    REFERENCES terms (term_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS sync_logs (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  source_id     INT UNSIGNED NOT NULL,
  mode          ENUM('full','incremental') NOT NULL,
  status        ENUM('running','success','partial','failed') NOT NULL,
  inserted      INT UNSIGNED NOT NULL DEFAULT 0,
  updated       INT UNSIGNED NOT NULL DEFAULT 0,
  skipped       INT UNSIGNED NOT NULL DEFAULT 0,
  failed        INT UNSIGNED NOT NULL DEFAULT 0,
  started_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  finished_at   DATETIME NULL,
  error_summary TEXT NULL,
  PRIMARY KEY (id),
  KEY idx_sync_logs_source (source_id, started_at),
  CONSTRAINT fk_sync_source FOREIGN KEY (source_id) REFERENCES sources (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Single row (id = 1). data_revision grows on every real data change;
-- computed_revision is set by the ML pipeline after a successful publish.
CREATE TABLE IF NOT EXISTS ml_state (
  id                TINYINT UNSIGNED NOT NULL DEFAULT 1,
  data_revision     BIGINT UNSIGNED NOT NULL DEFAULT 0,
  computed_revision BIGINT UNSIGNED NOT NULL DEFAULT 0,
  computed_at       DATETIME NULL,
  PRIMARY KEY (id),
  CONSTRAINT chk_ml_state_single CHECK (id = 1)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
