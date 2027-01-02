DROP TABLE video_preview_sprite;

ALTER TABLE s3_object
    DROP COLUMN preview_object_key,
    DROP COLUMN preview_locked_at,
    DROP COLUMN preview_fail_count,
    DROP COLUMN preview_disabled;

-- Bucket cleanup is manual on rollback.
DELETE FROM s3_object WHERE object_type IN ('preview_index', 'preview_sprite');

-- Flush deferred foreign key checks before altering s3_object.
SET CONSTRAINTS s3_object_derived_from_fkey IMMEDIATE;

-- PostgreSQL cannot drop individual enum values.
ALTER TYPE object_type RENAME TO object_type_with_previews;
CREATE TYPE object_type AS ENUM ('original', 'thumbnail', 'hls_playlist', 'hls_segment', 'avatar');
ALTER TABLE s3_object ALTER COLUMN object_type TYPE object_type USING object_type::TEXT::object_type;
DROP TYPE object_type_with_previews;
