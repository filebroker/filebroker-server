ALTER TABLE post
    ADD CONSTRAINT post_public_edit_requires_public CHECK (NOT public_edit OR public);

ALTER TABLE post_collection
    ADD CONSTRAINT post_collection_public_edit_requires_public CHECK (NOT public_edit OR public);

ALTER TABLE post_edit_history
    ADD CONSTRAINT post_edit_history_public_edit_requires_public CHECK (NOT public_edit OR public);

ALTER TABLE post_collection_edit_history
    ADD CONSTRAINT post_collection_edit_history_public_edit_requires_public CHECK (NOT public_edit OR public);
