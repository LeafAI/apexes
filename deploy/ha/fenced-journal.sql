-- Explicit, one-time install on a selected writable PostgreSQL primary.
-- This is an independent qualification journal, not exchange authority.
BEGIN;
CREATE SCHEMA apexes_ha;
REVOKE ALL ON SCHEMA apexes_ha FROM PUBLIC;
CREATE TABLE apexes_ha.head (
    scope uuid PRIMARY KEY CHECK (scope <> '00000000-0000-0000-0000-000000000000'),
    epoch bigint NOT NULL CHECK (epoch > 0),
    owner uuid NOT NULL CHECK (owner <> '00000000-0000-0000-0000-000000000000'),
    sequence bigint NOT NULL DEFAULT 0 CHECK (sequence >= 0),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    active boolean NOT NULL DEFAULT false
);
CREATE TABLE apexes_ha.ownership (
    scope uuid NOT NULL REFERENCES apexes_ha.head(scope),
    epoch bigint NOT NULL CHECK (epoch > 0),
    owner uuid NOT NULL,
    witness text NOT NULL CHECK (witness ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (scope, epoch),
    UNIQUE (scope, owner)
);
CREATE TABLE apexes_ha.entries (
    scope uuid NOT NULL,
    sequence bigint NOT NULL CHECK (sequence > 0),
    epoch bigint NOT NULL,
    operation uuid NOT NULL CHECK (operation <> '00000000-0000-0000-0000-000000000000'),
    prior_digest text NOT NULL CHECK (prior_digest ~ '^[0-9a-f]{64}$'),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (scope, sequence),
    UNIQUE (scope, operation),
    FOREIGN KEY (scope, epoch) REFERENCES apexes_ha.ownership(scope, epoch)
);

-- The witness is an independently retained external handoff receipt hash.
-- This function validates binding/CAS, not the truth of the receipt.
CREATE FUNCTION apexes_ha.activate(
    p_scope uuid, p_epoch bigint, p_owner uuid, p_sequence bigint,
    p_digest text, p_new_epoch bigint, p_new_owner uuid, p_witness text
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE h apexes_ha.head%ROWTYPE;
BEGIN
    SELECT * INTO STRICT h FROM apexes_ha.head WHERE scope = p_scope FOR UPDATE;
    IF p_epoch IS DISTINCT FROM h.epoch OR p_owner IS DISTINCT FROM h.owner
       OR p_sequence IS DISTINCT FROM h.sequence OR p_digest IS DISTINCT FROM h.digest
       OR h.active OR p_new_epoch IS NULL OR p_new_epoch <= h.epoch
       OR p_new_owner IS NULL OR p_new_owner = h.owner THEN
        RAISE EXCEPTION 'handoff refused' USING ERRCODE = '55000';
    END IF;
    INSERT INTO apexes_ha.ownership VALUES (p_scope, p_new_epoch, p_new_owner, p_witness);
    UPDATE apexes_ha.head SET epoch = p_new_epoch, owner = p_new_owner, active = true
        WHERE scope = p_scope;
    RETURN p_new_epoch;
END $$;

CREATE FUNCTION apexes_ha.freeze(p_scope uuid, p_epoch bigint, p_owner uuid)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE h apexes_ha.head%ROWTYPE;
BEGIN
    SELECT * INTO STRICT h FROM apexes_ha.head WHERE scope = p_scope FOR UPDATE;
    IF p_epoch IS DISTINCT FROM h.epoch OR p_owner IS DISTINCT FROM h.owner THEN
        RAISE EXCEPTION 'stale fence' USING ERRCODE = '55000';
    END IF;
    UPDATE apexes_ha.head SET active = false WHERE scope = p_scope;
    RETURN h.sequence;
END $$;

CREATE FUNCTION apexes_ha.append(
    p_scope uuid, p_epoch bigint, p_owner uuid, p_sequence bigint,
    p_prior text, p_digest text, p_operation uuid
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE h apexes_ha.head%ROWTYPE;
DECLARE e apexes_ha.entries%ROWTYPE;
BEGIN
    SELECT * INTO STRICT h FROM apexes_ha.head WHERE scope = p_scope FOR UPDATE;
    IF NOT h.active OR p_epoch IS DISTINCT FROM h.epoch OR p_owner IS DISTINCT FROM h.owner THEN
        RAISE EXCEPTION 'stale or inactive fence' USING ERRCODE = '55000';
    END IF;
    SELECT * INTO e FROM apexes_ha.entries WHERE scope = p_scope AND operation = p_operation;
    IF FOUND THEN
        IF e.epoch IS DISTINCT FROM p_epoch OR e.sequence IS DISTINCT FROM p_sequence
           OR e.prior_digest IS DISTINCT FROM p_prior OR e.digest IS DISTINCT FROM p_digest THEN
            RAISE EXCEPTION 'operation identity conflict' USING ERRCODE = '55000';
        END IF;
        RETURN e.sequence;
    END IF;
    IF p_sequence IS DISTINCT FROM h.sequence + 1 OR p_prior IS DISTINCT FROM h.digest THEN
        RAISE EXCEPTION 'journal head conflict' USING ERRCODE = '55000';
    END IF;
    INSERT INTO apexes_ha.entries VALUES (p_scope, p_sequence, p_epoch, p_operation, p_prior, p_digest);
    UPDATE apexes_ha.head SET sequence = p_sequence, digest = p_digest WHERE scope = p_scope;
    RETURN p_sequence;
END $$;
REVOKE ALL ON ALL TABLES IN SCHEMA apexes_ha FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA apexes_ha FROM PUBLIC;
COMMIT;
