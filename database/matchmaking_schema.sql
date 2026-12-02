-- Smart Helix: Matchmaking persistence schema.
-- Requires the base schema.sql.
-- Matchmaking state is independent of similarity and clustering.


CREATE TABLE IF NOT EXISTS potential_partners (
    profile_id BIGINT UNSIGNED NOT NULL,
    partner_id BIGINT UNSIGNED NOT NULL,
    match_score DECIMAL(7,6) NOT NULL,
    matched_skills JSON NOT NULL,
    match_reason TEXT NOT NULL,
    rank_position TINYINT UNSIGNED NOT NULL,
    data_revision BIGINT UNSIGNED NOT NULL,
    computed_at DATETIME(6) NOT NULL,

    PRIMARY KEY (profile_id, partner_id),

    UNIQUE KEY uq_partner_rank (
        profile_id, rank_position
    ),

    KEY idx_partner_id (partner_id),

    CONSTRAINT fk_matchmaking_profile
        FOREIGN KEY (profile_id)
        REFERENCES profiles (id)
        ON DELETE CASCADE,

    CONSTRAINT fk_matchmaking_partner
        FOREIGN KEY (partner_id)
        REFERENCES profiles (id)
        ON DELETE CASCADE,

    CONSTRAINT chk_matchmaking_no_self
        CHECK (profile_id <> partner_id),

    CONSTRAINT chk_matchmaking_score
        CHECK (match_score BETWEEN 0 AND 1),

    CONSTRAINT chk_matchmaking_rank
        CHECK (rank_position BETWEEN 1 AND 5)

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;


CREATE TABLE IF NOT EXISTS matchmaking_state (
    id TINYINT UNSIGNED NOT NULL DEFAULT 1,
    computed_revision BIGINT UNSIGNED NULL,
    computed_at DATETIME(6) NULL,
    recommendation_count BIGINT UNSIGNED
        NOT NULL DEFAULT 0,

    PRIMARY KEY (id),

    CONSTRAINT chk_matchmaking_state_single
        CHECK (id = 1)

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;


INSERT INTO matchmaking_state (
    id,
    computed_revision,
    computed_at,
    recommendation_count
)
VALUES (1, NULL, NULL, 0)
ON DUPLICATE KEY UPDATE id = id;