CREATE TABLE apexes_catalog_accounts (
    account_id UUID PRIMARY KEY CHECK (account_id <> '00000000-0000-0000-0000-000000000000'),
    network TEXT NOT NULL CHECK (network IN ('testnet', 'mainnet')),
    credentials_ref TEXT NOT NULL CHECK (credentials_ref ~ '^[a-z0-9-]{1,40}$'),
    UNIQUE (network, credentials_ref)
);

CREATE TABLE apexes_catalog_configs (
    account_id UUID NOT NULL REFERENCES apexes_catalog_accounts(account_id),
    revision BIGINT NOT NULL CHECK (revision > 0),
    payload TEXT NOT NULL CHECK (octet_length(payload) BETWEEN 1 AND 65536),
    sha256 TEXT NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (account_id, revision)
);
