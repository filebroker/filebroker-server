CREATE TABLE share_link (
    pk                   BIGSERIAL PRIMARY KEY,
    token                VARCHAR(32) NOT NULL UNIQUE,
    fk_post              BIGINT REFERENCES post(pk) ON DELETE CASCADE,
    fk_post_collection   BIGINT REFERENCES post_collection(pk) ON DELETE CASCADE,
    fk_create_user       BIGINT NOT NULL REFERENCES registered_user(pk) ON DELETE CASCADE,
    creation_timestamp   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expiration_timestamp TIMESTAMPTZ,
    revoked              BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (num_nonnulls(fk_post, fk_post_collection) = 1)
);

CREATE INDEX share_link_post_idx ON share_link(fk_post, creation_timestamp DESC, pk DESC)
    WHERE fk_post IS NOT NULL;
CREATE INDEX share_link_collection_idx ON share_link(fk_post_collection, creation_timestamp DESC, pk DESC)
    WHERE fk_post_collection IS NOT NULL;
CREATE INDEX share_link_create_user_idx ON share_link(fk_create_user, creation_timestamp DESC, pk DESC);
