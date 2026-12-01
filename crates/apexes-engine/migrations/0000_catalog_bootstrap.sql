CREATE TABLE IF NOT EXISTS apexes_catalog_migration (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    version BIGINT NOT NULL,
    sha256 TEXT NOT NULL
);
