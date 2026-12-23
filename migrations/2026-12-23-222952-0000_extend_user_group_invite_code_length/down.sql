ALTER TABLE user_group_invite ALTER COLUMN code TYPE VARCHAR(10);
ALTER TABLE user_group_audit_log ALTER COLUMN invite_code TYPE VARCHAR(10);

