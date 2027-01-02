// @generated automatically by Diesel CLI.

pub mod sql_types {
    #[derive(diesel::query_builder::QueryId, diesel::sql_types::SqlType)]
    #[diesel(postgres_type(name = "access_filter"))]
    #[diesel(enum_type)]
    pub struct AccessFilter;

    #[derive(diesel::query_builder::QueryId, diesel::sql_types::SqlType)]
    #[diesel(postgres_type(name = "broker_audit_action"))]
    #[diesel(enum_type)]
    pub struct BrokerAuditAction;

    #[derive(diesel::query_builder::QueryId, diesel::sql_types::SqlType)]
    #[diesel(postgres_type(name = "object_type"))]
    #[diesel(enum_type)]
    pub struct ObjectType;

    #[derive(diesel::query_builder::QueryId, diesel::sql_types::SqlType)]
    #[diesel(postgres_type(name = "stored_query_scope"))]
    #[diesel(enum_type)]
    pub struct StoredQueryScope;

    #[derive(diesel::query_builder::QueryId, diesel::sql_types::SqlType)]
    #[diesel(postgres_type(name = "tsvector", schema = "pg_catalog"))]
    pub struct Tsvector;

    #[derive(diesel::query_builder::QueryId, diesel::sql_types::SqlType)]
    #[diesel(postgres_type(name = "user_group_audit_action"))]
    #[diesel(enum_type)]
    pub struct UserGroupAuditAction;

    #[derive(diesel::query_builder::QueryId, diesel::sql_types::SqlType)]
    #[diesel(postgres_type(name = "xid8", schema = "pg_catalog"))]
    pub struct Xid8;
}

diesel::table! {
    apply_auto_tags_task (pk) {
        pk -> Int8,
        creation_timestamp -> Timestamptz,
        tag_to_apply -> Nullable<Int8>,
        #[max_length = 255]
        tag_category_to_apply -> Nullable<Varchar>,
        post_to_apply -> Nullable<Int8>,
        post_collection_to_apply -> Nullable<Int8>,
        locked_at -> Nullable<Timestamptz>,
        fail_count -> Int4,
    }
}

diesel::table! {
    broker (pk) {
        pk -> Int8,
        #[max_length = 255]
        name -> Varchar,
        #[max_length = 255]
        bucket -> Varchar,
        #[max_length = 2048]
        endpoint -> Varchar,
        #[max_length = 255]
        access_key -> Varchar,
        #[max_length = 255]
        secret_key -> Varchar,
        is_aws_region -> Bool,
        remove_duplicate_files -> Bool,
        fk_owner -> Int8,
        creation_timestamp -> Timestamptz,
        hls_enabled -> Bool,
        enable_presigned_get -> Bool,
        is_system_bucket -> Bool,
        description -> Nullable<Text>,
        total_quota -> Nullable<Int8>,
        disable_uploads -> Bool,
        quota_audit_locked_at -> Nullable<Timestamptz>,
        last_quota_audit -> Nullable<Timestamptz>,
    }
}

diesel::table! {
    broker_access (pk) {
        pk -> Int8,
        fk_broker -> Int8,
        fk_granted_group -> Nullable<Int8>,
        write -> Bool,
        quota -> Nullable<Int8>,
        fk_granted_by -> Int8,
        creation_timestamp -> Timestamptz,
        fk_granted_user -> Nullable<Int8>,
        public -> Bool,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::BrokerAuditAction;

    broker_audit_log (pk) {
        pk -> Int8,
        fk_broker -> Int8,
        fk_user -> Int8,
        action -> BrokerAuditAction,
        fk_target_group -> Nullable<Int8>,
        new_quota -> Nullable<Int8>,
        creation_timestamp -> Timestamptz,
        fk_target_user -> Nullable<Int8>,
    }
}

diesel::table! {
    deferred_s3_object_deletion (object_key) {
        #[max_length = 255]
        object_key -> Varchar,
        locked_at -> Nullable<Timestamptz>,
        fail_count -> Nullable<Int4>,
        fk_broker -> Int8,
    }
}

diesel::table! {
    email_confirmation_token (uuid) {
        uuid -> Uuid,
        expiry -> Timestamptz,
        invalidated -> Bool,
        fk_user -> Int8,
    }
}

diesel::table! {
    hls_audio_stream (stream_playlist) {
        #[max_length = 255]
        stream_playlist -> Varchar,
        #[max_length = 255]
        stream_file -> Varchar,
        #[max_length = 255]
        master_playlist -> Varchar,
        source_stream_index -> Int4,
        #[max_length = 32]
        language -> Nullable<Varchar>,
        title -> Nullable<Text>,
        is_default -> Bool,
        autoselect -> Bool,
        #[max_length = 64]
        source_codec -> Nullable<Varchar>,
        #[max_length = 64]
        codec -> Varchar,
        #[max_length = 32]
        bitrate -> Varchar,
        channels -> Nullable<Int4>,
    }
}

diesel::table! {
    hls_stream (stream_playlist) {
        #[max_length = 255]
        stream_playlist -> Varchar,
        #[max_length = 255]
        stream_file -> Varchar,
        #[max_length = 255]
        master_playlist -> Varchar,
        resolution -> Int4,
        #[max_length = 255]
        x264_preset -> Varchar,
        #[max_length = 255]
        target_bitrate -> Nullable<Varchar>,
        #[max_length = 255]
        min_bitrate -> Nullable<Varchar>,
        #[max_length = 255]
        max_bitrate -> Nullable<Varchar>,
        has_muxed_audio -> Bool,
    }
}

diesel::table! {
    hls_subtitle_stream (stream_playlist) {
        #[max_length = 255]
        stream_playlist -> Varchar,
        #[max_length = 255]
        stream_file -> Varchar,
        #[max_length = 255]
        master_playlist -> Varchar,
        source_stream_index -> Int4,
        #[max_length = 32]
        language -> Nullable<Varchar>,
        title -> Nullable<Text>,
        is_default -> Bool,
        autoselect -> Bool,
        forced -> Bool,
        #[max_length = 64]
        source_codec -> Nullable<Varchar>,
        #[max_length = 64]
        codec -> Varchar,
    }
}

diesel::table! {
    one_time_password (fk_user) {
        #[max_length = 255]
        password -> Varchar,
        expiry -> Timestamptz,
        invalidated -> Bool,
        fk_user -> Int8,
    }
}

diesel::table! {
    post (pk) {
        pk -> Int8,
        #[max_length = 2048]
        data_url -> Nullable<Varchar>,
        #[max_length = 2048]
        source_url -> Nullable<Varchar>,
        #[max_length = 300]
        title -> Nullable<Varchar>,
        creation_timestamp -> Timestamptz,
        fk_create_user -> Int8,
        score -> Int4,
        #[max_length = 255]
        s3_object -> Varchar,
        #[max_length = 2048]
        thumbnail_url -> Nullable<Varchar>,
        public -> Bool,
        public_edit -> Bool,
        description -> Nullable<Text>,
        edit_timestamp -> Timestamptz,
        fk_edit_user -> Int8,
    }
}

diesel::table! {
    post_collection (pk) {
        pk -> Int8,
        #[max_length = 255]
        title -> Varchar,
        fk_create_user -> Int8,
        creation_timestamp -> Timestamptz,
        public -> Bool,
        public_edit -> Bool,
        #[max_length = 255]
        poster_object_key -> Nullable<Varchar>,
        description -> Nullable<Text>,
        edit_timestamp -> Timestamptz,
        fk_edit_user -> Int8,
    }
}

diesel::table! {
    post_collection_edit_history (pk) {
        pk -> Int8,
        fk_post_collection -> Int8,
        fk_edit_user -> Int8,
        edit_timestamp -> Timestamptz,
        #[max_length = 300]
        title -> Varchar,
        title_changed -> Bool,
        public -> Bool,
        public_changed -> Bool,
        public_edit -> Bool,
        public_edit_changed -> Bool,
        description -> Nullable<Text>,
        description_changed -> Bool,
        #[max_length = 255]
        poster_object_key -> Nullable<Varchar>,
        poster_object_key_changed -> Bool,
        tags_changed -> Bool,
        group_access_changed -> Bool,
    }
}

diesel::table! {
    post_collection_edit_history_group_access (fk_post_collection_edit_history, fk_granted_group) {
        fk_post_collection_edit_history -> Int8,
        fk_granted_group -> Int8,
        write -> Bool,
        fk_granted_by -> Int8,
        creation_timestamp -> Timestamptz,
    }
}

diesel::table! {
    post_collection_edit_history_tag (fk_post_collection_edit_history, fk_tag) {
        fk_post_collection_edit_history -> Int8,
        fk_tag -> Int8,
        auto_matched -> Bool,
    }
}

diesel::table! {
    post_collection_group_access (fk_post_collection, fk_granted_group) {
        fk_post_collection -> Int8,
        fk_granted_group -> Int8,
        write -> Bool,
        fk_granted_by -> Int8,
        creation_timestamp -> Timestamptz,
    }
}

diesel::table! {
    post_collection_item (pk) {
        fk_post -> Int8,
        fk_post_collection -> Int8,
        fk_added_by -> Int8,
        creation_timestamp -> Timestamptz,
        pk -> Int8,
        ordinal -> Int4,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::Tsvector;

    post_collection_search_index (fk_post_collection) {
        fk_post_collection -> Int8,
        search_text -> Text,
        search_vector -> Nullable<Tsvector>,
    }
}

diesel::table! {
    post_collection_tag (fk_post_collection, fk_tag) {
        fk_post_collection -> Int8,
        fk_tag -> Int8,
        auto_matched -> Bool,
    }
}

diesel::table! {
    post_edit_history (pk) {
        pk -> Int8,
        fk_post -> Int8,
        fk_edit_user -> Int8,
        edit_timestamp -> Timestamptz,
        #[max_length = 2048]
        data_url -> Nullable<Varchar>,
        data_url_changed -> Bool,
        #[max_length = 2048]
        source_url -> Nullable<Varchar>,
        source_url_changed -> Bool,
        #[max_length = 300]
        title -> Nullable<Varchar>,
        title_changed -> Bool,
        public -> Bool,
        public_changed -> Bool,
        public_edit -> Bool,
        public_edit_changed -> Bool,
        description -> Nullable<Text>,
        description_changed -> Bool,
        tags_changed -> Bool,
        group_access_changed -> Bool,
    }
}

diesel::table! {
    post_edit_history_group_access (fk_post_edit_history, fk_granted_group) {
        fk_post_edit_history -> Int8,
        fk_granted_group -> Int8,
        write -> Bool,
        fk_granted_by -> Int8,
        creation_timestamp -> Timestamptz,
    }
}

diesel::table! {
    post_edit_history_tag (fk_post_edit_history, fk_tag) {
        fk_post_edit_history -> Int8,
        fk_tag -> Int8,
        auto_matched -> Bool,
    }
}

diesel::table! {
    post_group_access (fk_post, fk_granted_group) {
        fk_post -> Int8,
        fk_granted_group -> Int8,
        write -> Bool,
        fk_granted_by -> Int8,
        creation_timestamp -> Timestamptz,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::Tsvector;

    post_search_index (fk_post) {
        fk_post -> Int8,
        search_text -> Text,
        search_vector -> Nullable<Tsvector>,
    }
}

diesel::table! {
    post_tag (fk_post, fk_tag) {
        fk_post -> Int8,
        fk_tag -> Int8,
        auto_matched -> Bool,
    }
}

diesel::table! {
    reconcile_broker_quota_usage_task (pk) {
        pk -> Int8,
        fk_user -> Int8,
        fk_broker -> Int8,
        creation_timestamp -> Timestamptz,
        locked_at -> Nullable<Timestamptz>,
        fail_count -> Int4,
    }
}

diesel::table! {
    reconcile_tag_matching_counts_task (pk) {
        pk -> Int8,
        fk_tag -> Int8,
        creation_timestamp -> Timestamptz,
        reconcile_post_count -> Bool,
        reconcile_post_collection_count -> Bool,
        reconcile_user_group_count -> Bool,
        invalidation_version -> Int8,
        topology_version -> Int8,
        locked_at -> Nullable<Timestamptz>,
        fail_count -> Int4,
    }
}

diesel::table! {
    refresh_token (uuid) {
        uuid -> Uuid,
        expiry -> Timestamptz,
        invalidated -> Bool,
        fk_user -> Int8,
    }
}

diesel::table! {
    registered_user (pk) {
        pk -> Int8,
        #[max_length = 25]
        user_name -> Varchar,
        #[max_length = 255]
        password -> Varchar,
        #[max_length = 320]
        email -> Nullable<Varchar>,
        creation_timestamp -> Timestamptz,
        email_confirmed -> Bool,
        #[max_length = 32]
        display_name -> Nullable<Varchar>,
        jwt_version -> Int4,
        password_fail_count -> Int4,
        is_admin -> Bool,
        is_banned -> Bool,
        #[max_length = 255]
        avatar_object_key -> Nullable<Varchar>,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::ObjectType;

    s3_object (object_key) {
        #[max_length = 255]
        object_key -> Varchar,
        #[max_length = 64]
        sha256_hash -> Nullable<Bpchar>,
        size_bytes -> Int8,
        #[max_length = 255]
        mime_type -> Varchar,
        fk_broker -> Int8,
        fk_uploader -> Int8,
        #[max_length = 255]
        thumbnail_object_key -> Nullable<Varchar>,
        creation_timestamp -> Timestamptz,
        #[max_length = 255]
        filename -> Nullable<Varchar>,
        #[max_length = 255]
        hls_master_playlist -> Nullable<Varchar>,
        hls_disabled -> Bool,
        hls_locked_at -> Nullable<Timestamptz>,
        thumbnail_locked_at -> Nullable<Timestamptz>,
        hls_fail_count -> Nullable<Int4>,
        thumbnail_fail_count -> Nullable<Int4>,
        thumbnail_disabled -> Bool,
        metadata_locked_at -> Nullable<Timestamptz>,
        metadata_fail_count -> Nullable<Int4>,
        #[max_length = 255]
        derived_from -> Nullable<Varchar>,
        object_type -> ObjectType,
        #[max_length = 255]
        preview_object_key -> Nullable<Varchar>,
        preview_locked_at -> Nullable<Timestamptz>,
        preview_fail_count -> Nullable<Int4>,
        preview_disabled -> Bool,
    }
}

diesel::table! {
    s3_object_metadata (object_key) {
        #[max_length = 255]
        object_key -> Varchar,
        file_type -> Nullable<Text>,
        file_type_extension -> Nullable<Text>,
        mime_type -> Nullable<Text>,
        title -> Nullable<Text>,
        artist -> Nullable<Text>,
        album -> Nullable<Text>,
        album_artist -> Nullable<Text>,
        composer -> Nullable<Text>,
        genre -> Nullable<Text>,
        date -> Nullable<Timestamptz>,
        track_number -> Nullable<Int4>,
        disc_number -> Nullable<Int4>,
        duration -> Nullable<Interval>,
        width -> Nullable<Int4>,
        height -> Nullable<Int4>,
        size -> Nullable<Int8>,
        bit_rate -> Nullable<Int8>,
        format_name -> Nullable<Text>,
        format_long_name -> Nullable<Text>,
        video_stream_count -> Int4,
        video_codec_name -> Nullable<Text>,
        video_codec_long_name -> Nullable<Text>,
        video_frame_rate -> Nullable<Float8>,
        video_bit_rate_max -> Nullable<Int8>,
        audio_stream_count -> Int4,
        audio_codec_name -> Nullable<Text>,
        audio_codec_long_name -> Nullable<Text>,
        audio_sample_rate -> Nullable<Float8>,
        audio_channels -> Nullable<Int4>,
        audio_bit_rate_max -> Nullable<Int8>,
        raw -> Jsonb,
        loaded -> Bool,
        track_count -> Nullable<Int4>,
        disc_count -> Nullable<Int4>,
    }
}

diesel::table! {
    share_link (pk) {
        pk -> Int8,
        #[max_length = 32]
        token -> Varchar,
        fk_post -> Nullable<Int8>,
        fk_post_collection -> Nullable<Int8>,
        fk_create_user -> Int8,
        creation_timestamp -> Timestamptz,
        expiration_timestamp -> Nullable<Timestamptz>,
        revoked -> Bool,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::StoredQueryScope;

    stored_constriction (pk) {
        pk -> Int8,
        fk_user -> Nullable<Int8>,
        scope -> StoredQueryScope,
        #[max_length = 255]
        name -> Varchar,
        #[max_length = 1024]
        condition -> Varchar,
        creation_timestamp -> Timestamptz,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::StoredQueryScope;

    stored_query (pk) {
        pk -> Int8,
        fk_user -> Int8,
        scope -> StoredQueryScope,
        query_definition -> Jsonb,
        is_saved -> Bool,
        #[max_length = 255]
        name -> Nullable<Varchar>,
        creation_timestamp -> Timestamptz,
        last_used_timestamp -> Timestamptz,
    }
}

diesel::table! {
    tag (pk) {
        pk -> Int8,
        #[max_length = 50]
        tag_name -> Varchar,
        creation_timestamp -> Timestamptz,
        fk_create_user -> Int8,
        edit_timestamp -> Timestamptz,
        fk_edit_user -> Int8,
        #[max_length = 255]
        tag_category -> Nullable<Varchar>,
        #[max_length = 1023]
        auto_match_condition_post -> Nullable<Varchar>,
        #[max_length = 1023]
        auto_match_condition_collection -> Nullable<Varchar>,
        compiled_auto_match_condition_post -> Nullable<Text>,
        compiled_auto_match_condition_collection -> Nullable<Text>,
        matching_post_count -> Int8,
        matching_post_collection_count -> Int8,
        matching_user_group_count -> Int8,
    }
}

diesel::table! {
    tag_alias (fk_source, fk_target) {
        fk_source -> Int8,
        fk_target -> Int8,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::Xid8;

    tag_cache_generation (singleton) {
        singleton -> Bool,
        generation -> Int8,
        last_transaction_id -> Nullable<Xid8>,
    }
}

diesel::table! {
    tag_category (id) {
        #[max_length = 255]
        id -> Varchar,
        #[max_length = 255]
        label -> Varchar,
        #[max_length = 1023]
        auto_match_condition_post -> Nullable<Varchar>,
        #[max_length = 1023]
        auto_match_condition_collection -> Nullable<Varchar>,
    }
}

diesel::table! {
    tag_closure_table (pk) {
        pk -> Int8,
        fk_parent -> Int8,
        fk_child -> Int8,
        depth -> Int4,
    }
}

diesel::table! {
    tag_edge (fk_parent, fk_child) {
        fk_parent -> Int8,
        fk_child -> Int8,
    }
}

diesel::table! {
    tag_edit_history (pk) {
        pk -> Int8,
        fk_tag -> Int8,
        fk_edit_user -> Int8,
        edit_timestamp -> Timestamptz,
        #[max_length = 255]
        tag_category -> Nullable<Varchar>,
        tag_category_changed -> Bool,
        parents_changed -> Bool,
        aliases_changed -> Bool,
    }
}

diesel::table! {
    tag_edit_history_alias (fk_tag_edit_history, fk_alias) {
        fk_tag_edit_history -> Int8,
        fk_alias -> Int8,
    }
}

diesel::table! {
    tag_edit_history_parent (fk_tag_edit_history, fk_parent) {
        fk_tag_edit_history -> Int8,
        fk_parent -> Int8,
    }
}

diesel::table! {
    user_group (pk) {
        pk -> Int8,
        #[max_length = 255]
        name -> Varchar,
        public -> Bool,
        fk_owner -> Int8,
        creation_timestamp -> Timestamptz,
        description -> Nullable<Text>,
        allow_member_invite -> Bool,
        #[max_length = 255]
        avatar_object_key -> Nullable<Varchar>,
        fk_create_user -> Int8,
        edit_timestamp -> Timestamptz,
        fk_edit_user -> Int8,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::UserGroupAuditAction;

    user_group_audit_log (pk) {
        pk -> Int8,
        fk_user_group -> Int8,
        fk_user -> Int8,
        action -> UserGroupAuditAction,
        fk_target_user -> Nullable<Int8>,
        #[max_length = 16]
        invite_code -> Nullable<Varchar>,
        reason -> Nullable<Text>,
        creation_timestamp -> Timestamptz,
    }
}

diesel::table! {
    user_group_edit_history (pk) {
        pk -> Int8,
        fk_user_group -> Int8,
        fk_edit_user -> Int8,
        edit_timestamp -> Timestamptz,
        #[max_length = 255]
        name -> Varchar,
        name_changed -> Bool,
        public -> Bool,
        public_changed -> Bool,
        description -> Nullable<Text>,
        description_changed -> Bool,
        allow_member_invite -> Bool,
        allow_member_invite_changed -> Bool,
        tags_changed -> Bool,
    }
}

diesel::table! {
    user_group_edit_history_tag (fk_user_group_edit_history, fk_tag) {
        fk_user_group_edit_history -> Int8,
        fk_tag -> Int8,
        auto_matched -> Bool,
    }
}

diesel::table! {
    user_group_invite (code) {
        #[max_length = 16]
        code -> Varchar,
        fk_user_group -> Int8,
        fk_create_user -> Int8,
        fk_invited_user -> Nullable<Int8>,
        creation_timestamp -> Timestamptz,
        expiration_timestamp -> Nullable<Timestamptz>,
        last_used_timestamp -> Nullable<Timestamptz>,
        max_uses -> Nullable<Int4>,
        uses_count -> Int4,
        revoked -> Bool,
    }
}

diesel::table! {
    user_group_membership (fk_user, fk_group) {
        fk_group -> Int8,
        fk_user -> Int8,
        administrator -> Bool,
        revoked -> Bool,
        fk_granted_by -> Int8,
        creation_timestamp -> Timestamptz,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::Tsvector;

    user_group_search_index (fk_user_group) {
        fk_user_group -> Int8,
        search_text -> Text,
        search_vector -> Nullable<Tsvector>,
    }
}

diesel::table! {
    user_group_tag (fk_user_group, fk_tag) {
        fk_user_group -> Int8,
        fk_tag -> Int8,
        auto_matched -> Bool,
    }
}

diesel::table! {
    use diesel::sql_types::*;
    use super::sql_types::AccessFilter;

    user_preferences (fk_user) {
        fk_user -> Int8,
        advanced_query_mode -> Bool,
        auto_play_audio -> Bool,
        auto_play_video -> Bool,
        auto_play_audio_in_collection -> Bool,
        auto_play_video_in_collection -> Bool,
        default_access_filter -> AccessFilter,
    }
}

diesel::table! {
    video_preview_sprite (sprite_object_key) {
        #[max_length = 255]
        sprite_object_key -> Varchar,
        #[max_length = 255]
        preview_object_key -> Varchar,
    }
}

diesel::joinable!(apply_auto_tags_task -> post (post_to_apply));
diesel::joinable!(apply_auto_tags_task -> post_collection (post_collection_to_apply));
diesel::joinable!(apply_auto_tags_task -> tag (tag_to_apply));
diesel::joinable!(apply_auto_tags_task -> tag_category (tag_category_to_apply));
diesel::joinable!(broker -> registered_user (fk_owner));
diesel::joinable!(broker_access -> broker (fk_broker));
diesel::joinable!(broker_access -> user_group (fk_granted_group));
diesel::joinable!(broker_audit_log -> broker (fk_broker));
diesel::joinable!(broker_audit_log -> user_group (fk_target_group));
diesel::joinable!(deferred_s3_object_deletion -> broker (fk_broker));
diesel::joinable!(email_confirmation_token -> registered_user (fk_user));
diesel::joinable!(one_time_password -> registered_user (fk_user));
diesel::joinable!(post -> s3_object (s3_object));
diesel::joinable!(post_collection -> s3_object (poster_object_key));
diesel::joinable!(post_collection_edit_history -> post_collection (fk_post_collection));
diesel::joinable!(post_collection_edit_history -> registered_user (fk_edit_user));
diesel::joinable!(post_collection_edit_history_group_access -> post_collection_edit_history (fk_post_collection_edit_history));
diesel::joinable!(post_collection_edit_history_group_access -> registered_user (fk_granted_by));
diesel::joinable!(post_collection_edit_history_group_access -> user_group (fk_granted_group));
diesel::joinable!(post_collection_edit_history_tag -> post_collection_edit_history (fk_post_collection_edit_history));
diesel::joinable!(post_collection_edit_history_tag -> tag (fk_tag));
diesel::joinable!(post_collection_group_access -> post_collection (fk_post_collection));
diesel::joinable!(post_collection_group_access -> registered_user (fk_granted_by));
diesel::joinable!(post_collection_group_access -> user_group (fk_granted_group));
diesel::joinable!(post_collection_item -> post (fk_post));
diesel::joinable!(post_collection_item -> post_collection (fk_post_collection));
diesel::joinable!(post_collection_item -> registered_user (fk_added_by));
diesel::joinable!(post_collection_search_index -> post_collection (fk_post_collection));
diesel::joinable!(post_collection_tag -> post_collection (fk_post_collection));
diesel::joinable!(post_collection_tag -> tag (fk_tag));
diesel::joinable!(post_edit_history -> post (fk_post));
diesel::joinable!(post_edit_history -> registered_user (fk_edit_user));
diesel::joinable!(post_edit_history_group_access -> post_edit_history (fk_post_edit_history));
diesel::joinable!(post_edit_history_group_access -> registered_user (fk_granted_by));
diesel::joinable!(post_edit_history_group_access -> user_group (fk_granted_group));
diesel::joinable!(post_edit_history_tag -> post_edit_history (fk_post_edit_history));
diesel::joinable!(post_edit_history_tag -> tag (fk_tag));
diesel::joinable!(post_group_access -> post (fk_post));
diesel::joinable!(post_group_access -> registered_user (fk_granted_by));
diesel::joinable!(post_group_access -> user_group (fk_granted_group));
diesel::joinable!(post_search_index -> post (fk_post));
diesel::joinable!(post_tag -> post (fk_post));
diesel::joinable!(post_tag -> tag (fk_tag));
diesel::joinable!(reconcile_broker_quota_usage_task -> broker (fk_broker));
diesel::joinable!(reconcile_broker_quota_usage_task -> registered_user (fk_user));
diesel::joinable!(reconcile_tag_matching_counts_task -> tag (fk_tag));
diesel::joinable!(refresh_token -> registered_user (fk_user));
diesel::joinable!(s3_object -> broker (fk_broker));
diesel::joinable!(s3_object_metadata -> s3_object (object_key));
diesel::joinable!(share_link -> post (fk_post));
diesel::joinable!(share_link -> post_collection (fk_post_collection));
diesel::joinable!(share_link -> registered_user (fk_create_user));
diesel::joinable!(stored_constriction -> registered_user (fk_user));
diesel::joinable!(stored_query -> registered_user (fk_user));
diesel::joinable!(tag -> tag_category (tag_category));
diesel::joinable!(tag_edit_history -> registered_user (fk_edit_user));
diesel::joinable!(tag_edit_history -> tag (fk_tag));
diesel::joinable!(tag_edit_history -> tag_category (tag_category));
diesel::joinable!(tag_edit_history_alias -> tag (fk_alias));
diesel::joinable!(tag_edit_history_alias -> tag_edit_history (fk_tag_edit_history));
diesel::joinable!(tag_edit_history_parent -> tag (fk_parent));
diesel::joinable!(tag_edit_history_parent -> tag_edit_history (fk_tag_edit_history));
diesel::joinable!(user_group -> s3_object (avatar_object_key));
diesel::joinable!(user_group_audit_log -> user_group (fk_user_group));
diesel::joinable!(user_group_edit_history -> registered_user (fk_edit_user));
diesel::joinable!(user_group_edit_history -> user_group (fk_user_group));
diesel::joinable!(user_group_edit_history_tag -> tag (fk_tag));
diesel::joinable!(user_group_edit_history_tag -> user_group_edit_history (fk_user_group_edit_history));
diesel::joinable!(user_group_invite -> user_group (fk_user_group));
diesel::joinable!(user_group_membership -> user_group (fk_group));
diesel::joinable!(user_group_search_index -> user_group (fk_user_group));
diesel::joinable!(user_group_tag -> tag (fk_tag));
diesel::joinable!(user_group_tag -> user_group (fk_user_group));
diesel::joinable!(user_preferences -> registered_user (fk_user));

diesel::allow_tables_to_appear_in_same_query!(
    apply_auto_tags_task,
    broker,
    broker_access,
    broker_audit_log,
    deferred_s3_object_deletion,
    email_confirmation_token,
    hls_audio_stream,
    hls_stream,
    hls_subtitle_stream,
    one_time_password,
    post,
    post_collection,
    post_collection_edit_history,
    post_collection_edit_history_group_access,
    post_collection_edit_history_tag,
    post_collection_group_access,
    post_collection_item,
    post_collection_search_index,
    post_collection_tag,
    post_edit_history,
    post_edit_history_group_access,
    post_edit_history_tag,
    post_group_access,
    post_search_index,
    post_tag,
    reconcile_broker_quota_usage_task,
    reconcile_tag_matching_counts_task,
    refresh_token,
    registered_user,
    s3_object,
    s3_object_metadata,
    share_link,
    stored_constriction,
    stored_query,
    tag,
    tag_alias,
    tag_cache_generation,
    tag_category,
    tag_closure_table,
    tag_edge,
    tag_edit_history,
    tag_edit_history_alias,
    tag_edit_history_parent,
    user_group,
    user_group_audit_log,
    user_group_edit_history,
    user_group_edit_history_tag,
    user_group_invite,
    user_group_membership,
    user_group_search_index,
    user_group_tag,
    user_preferences,
    video_preview_sprite,
);
