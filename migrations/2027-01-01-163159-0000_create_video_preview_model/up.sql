ALTER TYPE object_type ADD VALUE 'preview_index';
ALTER TYPE object_type ADD VALUE 'preview_sprite';

ALTER TABLE s3_object
    ADD COLUMN preview_object_key VARCHAR(255) REFERENCES s3_object(object_key),
    ADD COLUMN preview_locked_at TIMESTAMPTZ,
    ADD COLUMN preview_fail_count INTEGER,
    ADD COLUMN preview_disabled BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX s3_object_preview_object_key_idx ON s3_object(preview_object_key)
    WHERE preview_object_key IS NOT NULL;

-- The WebVTT index maps timestamps to tiles. Track the backing objects for cleanup.
CREATE TABLE video_preview_sprite (
    sprite_object_key  VARCHAR(255) PRIMARY KEY REFERENCES s3_object(object_key) ON DELETE CASCADE,
    preview_object_key VARCHAR(255) NOT NULL REFERENCES s3_object(object_key) ON DELETE CASCADE
);

CREATE INDEX video_preview_sprite_preview_object_key_idx ON video_preview_sprite(preview_object_key);
