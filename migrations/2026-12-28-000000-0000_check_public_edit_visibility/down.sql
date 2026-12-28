ALTER TABLE post_collection_edit_history
    DROP CONSTRAINT post_collection_edit_history_public_edit_requires_public;

ALTER TABLE post_edit_history
    DROP CONSTRAINT post_edit_history_public_edit_requires_public;

ALTER TABLE post_collection
    DROP CONSTRAINT post_collection_public_edit_requires_public;

ALTER TABLE post
    DROP CONSTRAINT post_public_edit_requires_public;
