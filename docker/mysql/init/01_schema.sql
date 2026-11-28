CREATE TABLE IF NOT EXISTS athlete_bio (
    athlete_id INT,
    name VARCHAR(255),
    sex VARCHAR(20),
    born VARCHAR(100),
    height VARCHAR(20),
    weight VARCHAR(20),
    country VARCHAR(255),
    country_noc VARCHAR(10),
    description TEXT,
    special_notes TEXT
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS athlete_event_results (
    edition VARCHAR(100),
    edition_id INT,
    country_noc VARCHAR(10),
    sport VARCHAR(100),
    event VARCHAR(255),
    result_id INT,
    athlete VARCHAR(255),
    athlete_id INT,
    pos VARCHAR(50),
    medal VARCHAR(20) NULL,
    isTeamSport VARCHAR(10)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS athlete_enriched_agg (
    sport VARCHAR(100),
    medal VARCHAR(20) NULL,
    sex VARCHAR(20),
    country_noc VARCHAR(10),
    avg_height DOUBLE,
    avg_weight DOUBLE,
    `timestamp` TIMESTAMP
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
