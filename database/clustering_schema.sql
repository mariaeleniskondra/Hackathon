-- Smart Helix: Clustering persistence schema.
-- Requires the base schema.sql.
-- Clustering state is independent of similarity and matchmaking.

CREATE TABLE IF NOT EXISTS cluster_assignments (
    profile_id BIGINT UNSIGNED NOT NULL,
    cluster_id INT UNSIGNED NOT NULL,
    cluster_label VARCHAR(255) NOT NULL,
    cluster_size BIGINT UNSIGNED NOT NULL,
    data_revision BIGINT UNSIGNED NOT NULL,
    computed_at DATETIME(6) NOT NULL,

    PRIMARY KEY (profile_id),

    KEY idx_cluster_id (cluster_id),
    KEY idx_cluster_revision (data_revision),

    CONSTRAINT fk_clustering_profile
        FOREIGN KEY (profile_id)
        REFERENCES profiles (id)
        ON DELETE CASCADE,

    CONSTRAINT chk_clustering_size
        CHECK (cluster_size > 0),

    CONSTRAINT chk_clustering_label
        CHECK (CHAR_LENGTH(TRIM(cluster_label)) > 0)

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;


CREATE TABLE IF NOT EXISTS clustering_state (
    id TINYINT UNSIGNED NOT NULL DEFAULT 1,
    computed_revision BIGINT UNSIGNED NULL,
    computed_at DATETIME(6) NULL,
    selected_k INT UNSIGNED NULL,
    silhouette_score DOUBLE NULL,

    assignment_count BIGINT UNSIGNED
        NOT NULL DEFAULT 0,

    eligible_count BIGINT UNSIGNED
        NOT NULL DEFAULT 0,

    input_profile_count BIGINT UNSIGNED
        NOT NULL DEFAULT 0,

    PRIMARY KEY (id),

    CONSTRAINT chk_clustering_state_single
        CHECK (id = 1),

    CONSTRAINT chk_clustering_selected_k
        CHECK (selected_k IS NULL OR selected_k >= 2),

    CONSTRAINT chk_clustering_silhouette
        CHECK (
            silhouette_score IS NULL
            OR silhouette_score BETWEEN -1 AND 1
        ),

    CONSTRAINT chk_clustering_assignment_count
        CHECK (assignment_count = eligible_count),

    CONSTRAINT chk_clustering_eligible_count
        CHECK (eligible_count <= input_profile_count)

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;


INSERT INTO clustering_state (
    id,
    computed_revision,
    computed_at,
    selected_k,
    silhouette_score,
    assignment_count,
    eligible_count,
    input_profile_count
)
VALUES (1, NULL, NULL, NULL, NULL, 0, 0, 0)
ON DUPLICATE KEY UPDATE id = id;