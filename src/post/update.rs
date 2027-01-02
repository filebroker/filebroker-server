use chrono::Utc;
use diesel::{
    BoolExpressionMethods, ExpressionMethods, OptionalExtension, QueryDsl, Table,
    dsl::{self, not},
    sql_types::BigInt,
    upsert::excluded,
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde::Deserialize;
use validator::Validate;
use warp::{reject::Rejection, reply::Reply};

use super::{
    EditPermissions, GroupAccessDefinition, load_post_collection_detailed, load_post_detailed,
    report_inaccessible_group_pks,
};
use crate::model::{ApplyAutoTagsTask, ObjectType, S3Object, is_system_user};
use crate::tag::auto_matching::{
    create_apply_auto_tags_for_collection_task, create_apply_auto_tags_for_post_task,
    spawn_apply_auto_tags_task,
};
use crate::tag::create::get_or_create_tags;
use crate::{
    acquire_db_connection,
    error::{Error, TransactionRuntimeError},
    model::{
        NewPostCollectionEditHistory, NewPostCollectionItem, NewPostEditHistory, Post,
        PostCollection, PostCollectionEditHistory, PostCollectionEditHistoryGroupAccess,
        PostCollectionEditHistoryTag, PostCollectionGroupAccess, PostCollectionTag,
        PostCollectionUpdateOptional, PostEditHistory, PostEditHistoryGroupAccess,
        PostEditHistoryTag, PostGroupAccess, PostTag, PostUpdateOptional, Tag, User,
    },
    perms,
    post::{load_post_collection_poster_object, report_inaccessible_post_pks},
    query::{self, AccessFilter, load_and_report_missing_pks},
    retry_on_constraint_violation, run_serializable_transaction,
    schema::{
        post, post_collection, post_collection_edit_history,
        post_collection_edit_history_group_access, post_collection_edit_history_tag,
        post_collection_group_access, post_collection_item, post_collection_tag, post_edit_history,
        post_edit_history_group_access, post_edit_history_tag, post_group_access, post_tag,
        s3_object, tag,
    },
    tag::{
        TagUsage, filter_redundant_tags, get_source_object_tag, sanitize_request_tags,
        validate_tags,
    },
    util::{NOT_BLANK_REGEX, dedup_vec, dedup_vec_optional, dedup_vecs_optional},
};

macro_rules! handle_object_tag_update {
    ($source_object_pk:expr, $tag_relation_entity:ident, $tag_relation_table:ident, $fk_source_object:ident, $tags_overwrite:expr, $tag_pks_overwrite:expr, $added_tags:expr, $added_tag_pks:expr, $removed_tag_pks:expr, $connection:expr, $user:expr) => {{
        let mut mutated_tags = false;

        let curr_tags = get_source_object_tag!(
            $tag_relation_table,
            $source_object_pk,
            $tag_relation_table::$fk_source_object,
            $connection
        );
        let curr_tag_pks = curr_tags.iter().map(|tag_usage| tag_usage.tag.pk).collect::<std::collections::HashSet<_>>();

        if let Some(ref tags_overwrite) = $tags_overwrite {
            match $added_tags {
                Some(ref mut added_tags) => added_tags.append(&mut tags_overwrite.clone()),
                None => $added_tags = Some(tags_overwrite.clone()),
            }
        }
        if let Some(ref tag_pks_overwrite) = $tag_pks_overwrite {
            match $added_tag_pks {
                Some(ref mut added_tag_pks) => added_tag_pks.append(&mut tag_pks_overwrite.clone()),
                None => $added_tag_pks = Some(tag_pks_overwrite.clone()),
            }
        }

        if let Some(ref added_tags) = $added_tags {
            let mut tag_names = sanitize_request_tags(added_tags);
            dedup_vec(&mut tag_names);
            let (existing_tags, created_tags) = get_or_create_tags($connection, &tag_names, $user).await?;
            match $added_tag_pks {
                Some(ref mut added_tag_pks) => {
                    existing_tags
                        .iter()
                        .for_each(|tag| added_tag_pks.push(tag.pk));
                    created_tags
                        .iter()
                        .for_each(|tag| added_tag_pks.push(tag.pk));
                }
                None => {
                    let mut vec = Vec::with_capacity(existing_tags.len() + created_tags.len());
                    existing_tags.iter().for_each(|tag| vec.push(tag.pk));
                    created_tags.iter().for_each(|tag| vec.push(tag.pk));
                    $added_tag_pks = Some(vec);
                }
            }
        }

        if let Some(ref added_tag_pks) = $added_tag_pks {
            // only handle tag insertion if any of the added (or overwritten) tags are not already present
            if !added_tag_pks.is_empty() && added_tag_pks.iter().any(|tag_pk| !curr_tag_pks.contains(tag_pk)) {
                let mut loaded_tags =
                    load_and_report_missing_pks!(Tag, tag, added_tag_pks, $connection)?;
                loaded_tags.extend(curr_tags.iter().map(|tag_usage| tag_usage.tag.clone()));
                dedup_vec(&mut loaded_tags);
                filter_redundant_tags(&mut loaded_tags, $connection).await?;

                // remove current tags that are now redundant, that means remove all currently set tags that have been removed by filter_redundant_tags
                let mut curr_tag_pks_to_remove = curr_tag_pks
                    .iter()
                    .cloned()
                    .filter(|tag_pk| !loaded_tags.iter().any(|tag| tag.pk == *tag_pk))
                    .collect::<Vec<_>>();

                if !curr_tag_pks_to_remove.is_empty() {
                    match $removed_tag_pks {
                        Some(ref mut removed_tag_pks) => {
                            removed_tag_pks.append(&mut curr_tag_pks_to_remove)
                        }
                        None => $removed_tag_pks = Some(curr_tag_pks_to_remove),
                    }
                }

                let new_object_tags = added_tag_pks
                    .iter()
                    .filter(|tag_pk| loaded_tags.iter().any(|tag| tag.pk == **tag_pk) && !curr_tag_pks.contains(*tag_pk))
                    .map(|tag_pk| $tag_relation_entity {
                        $fk_source_object: $source_object_pk,
                        fk_tag: *tag_pk,
                        auto_matched: crate::model::is_system_user($user),
                    })
                    .collect::<Vec<_>>();

                if !new_object_tags.is_empty() {
                    let row_count = diesel::insert_into($tag_relation_table::table)
                        .values(&new_object_tags)
                        .on_conflict_do_nothing()
                        .execute($connection)
                        .await?;

                    mutated_tags = row_count > 0;
                }
            }
        }

        // if tags are overwritten, remove all previously set tags that are not in the new set
        if $tags_overwrite.is_some() || $tag_pks_overwrite.is_some() {
            if let Some(ref added_tag_pks) = $added_tag_pks {
                let mut curr_tag_pks_to_remove = curr_tag_pks
                    .into_iter()
                    .filter(|tag_pk| !added_tag_pks.contains(tag_pk))
                    .collect::<Vec<_>>();

                if !curr_tag_pks_to_remove.is_empty() {
                    match $removed_tag_pks {
                        Some(ref mut removed_tag_pks) => {
                            removed_tag_pks.append(&mut curr_tag_pks_to_remove)
                        }
                        None => $removed_tag_pks = Some(curr_tag_pks_to_remove),
                    }
                }
            } else {
                if !curr_tag_pks.is_empty() {
                    let mut curr_tag_pks = Vec::from_iter(curr_tag_pks);
                    match $removed_tag_pks {
                        Some(ref mut removed_tag_pks) => {
                            removed_tag_pks.append(&mut curr_tag_pks)
                        }
                        None => $removed_tag_pks = Some(curr_tag_pks),
                    }
                }
            }
        }

        if let Some(ref removed_tag_pks) = $removed_tag_pks {
            if !removed_tag_pks.is_empty() {
                let row_count = diesel::delete(
                    $tag_relation_table::table.filter(
                        $tag_relation_table::$fk_source_object
                            .eq($source_object_pk)
                            .and($tag_relation_table::fk_tag.eq_any(removed_tag_pks)),
                    ),
                )
                .execute($connection)
                .await?;
                mutated_tags |= row_count > 0;
            }
        }

        if $added_tag_pks
            .as_ref()
            .map(|v| !v.is_empty())
            .unwrap_or(false)
        {
            let curr_tag_count = $tag_relation_table::table
                .filter($tag_relation_table::$fk_source_object.eq($source_object_pk))
                .count()
                .get_result::<i64>($connection)
                .await?;

            if curr_tag_count > 100 {
                return Err(TransactionRuntimeError::Rollback(
                    Error::InvalidRequestInputError(format!(
                        "Cannot supply more than 100 tags, supplied: {}",
                        curr_tag_count
                    )),
                ));
            }
        }

        if mutated_tags {
            Some(curr_tags)
        } else {
            None
        }
    }};
}

pub(crate) use handle_object_tag_update;

macro_rules! handle_object_group_access_update {
    ($source_object_pk:expr, $group_access_relation_entity:ident, $group_access_relation_table:ident, $fk_source_object:ident, $group_access_overwrite:expr, $added_group_access:expr, $removed_group_access:expr, $can_manage_access:expr, $user:expr, $connection:expr) => {{
        if $group_access_overwrite.is_none()
            && $added_group_access.is_none()
            && $removed_group_access.is_none()
        {
            None
        } else {
            let previous_group_access = $group_access_relation_table::table
                .filter($group_access_relation_table::$fk_source_object.eq($source_object_pk))
                .load::<$group_access_relation_entity>($connection)
                .await?;

            let mut removed_groups = false;
            let added_groups = if $group_access_overwrite.is_some() || $added_group_access.is_some()
            {
                let mut added_group_access = $added_group_access.clone().unwrap_or_default();

                if let Some(ref group_access_overwrite) = $group_access_overwrite {
                    let group_access_overwrite_pks = group_access_overwrite
                        .iter()
                        .map(|group_access| group_access.group_pk)
                        .collect::<Vec<_>>();
                    let relevant_group_access_overwrite = group_access_overwrite
                        .iter()
                        .filter(|group_access| {
                            !previous_group_access.iter().any(|curr_group| {
                                curr_group.fk_granted_group == group_access.group_pk
                                    && curr_group.write == group_access.write
                            })
                        })
                        .map(|group_access| group_access.group_pk)
                        .collect::<Vec<_>>();

                    if !$can_manage_access
                        && (!relevant_group_access_overwrite.is_empty()
                            || previous_group_access
                                .iter()
                                .any(|g| !group_access_overwrite_pks.contains(&g.fk_granted_group)))
                    {
                        return Err(Error::InaccessibleObjectError($source_object_pk).into());
                    }
                    let row_count = diesel::delete(
                        $group_access_relation_table::table.filter(
                            $group_access_relation_table::$fk_source_object
                                .eq($source_object_pk)
                                .and(
                                    not($group_access_relation_table::fk_granted_group
                                        .eq_any(&group_access_overwrite_pks))
                                    .or($group_access_relation_table::fk_granted_group
                                        .eq_any(&relevant_group_access_overwrite)),
                                ),
                        ),
                    )
                    .execute($connection)
                    .await?;
                    removed_groups = row_count > 0;

                    group_access_overwrite
                        .iter()
                        .filter(|group_access| {
                            relevant_group_access_overwrite.contains(&group_access.group_pk)
                        })
                        .for_each(|group_access| added_group_access.push(*group_access));
                }

                added_group_access.retain_mut(|group_access| {
                    !previous_group_access.iter().any(|curr_group| {
                        curr_group.fk_granted_group == group_access.group_pk
                            && curr_group.write == group_access.write
                    })
                });

                if !added_group_access.is_empty() {
                    if !$can_manage_access {
                        return Err(Error::InaccessibleObjectError($source_object_pk).into());
                    }
                    let group_pks = added_group_access
                        .iter()
                        .filter(|g| {
                            !previous_group_access
                                .iter()
                                .any(|a| a.fk_granted_group == g.group_pk)
                        })
                        .map(|g| g.group_pk)
                        .collect::<Vec<_>>();
                    if !group_pks.is_empty() {
                        report_inaccessible_group_pks(&group_pks, $user, $connection).await?;
                    }

                    let new_object_group_access = added_group_access
                        .iter()
                        .map(|group_access| $group_access_relation_entity {
                            $fk_source_object: $source_object_pk,
                            fk_granted_group: group_access.group_pk,
                            write: group_access.write,
                            fk_granted_by: $user.pk,
                            creation_timestamp: Utc::now(),
                        })
                        .collect::<Vec<_>>();

                    let res = diesel::insert_into($group_access_relation_table::table)
                        .values(&new_object_group_access)
                        .on_conflict((
                            $group_access_relation_table::$fk_source_object,
                            $group_access_relation_table::fk_granted_group,
                        ))
                        .do_update()
                        .set(
                            $group_access_relation_table::write
                                .eq(excluded($group_access_relation_table::write)),
                        )
                        .execute($connection)
                        .await
                        .map_err(retry_on_constraint_violation)?;

                    res > 0
                } else {
                    false
                }
            } else {
                false
            };

            removed_groups |= if let Some(ref removed_group_access) = $removed_group_access {
                if !removed_group_access.is_empty() {
                    if !$can_manage_access {
                        return Err(Error::InaccessibleObjectError($source_object_pk).into());
                    }
                    let row_count = diesel::delete(
                        $group_access_relation_table::table.filter(
                            $group_access_relation_table::$fk_source_object
                                .eq($source_object_pk)
                                .and(
                                    $group_access_relation_table::fk_granted_group
                                        .eq_any(removed_group_access),
                                ),
                        ),
                    )
                    .execute($connection)
                    .await?;
                    row_count > 0
                } else {
                    false
                }
            } else {
                false
            };

            if added_groups {
                let curr_group_count = $group_access_relation_table::table
                    .filter($group_access_relation_table::$fk_source_object.eq($source_object_pk))
                    .count()
                    .get_result::<i64>($connection)
                    .await?;

                if curr_group_count > 50 {
                    return Err(TransactionRuntimeError::Rollback(
                        Error::InvalidRequestInputError(format!(
                            "Cannot supply more than 50 groups, supplied: {}",
                            curr_group_count
                        )),
                    ));
                }
            }

            if added_groups || removed_groups {
                Some(previous_group_access)
            } else {
                None
            }
        }
    }};
}

#[derive(Clone, Deserialize, Validate)]
pub struct EditPostRequest {
    #[validate(length(max = 100), custom(function = "validate_tags"))]
    pub tags_overwrite: Option<Vec<String>>,
    #[validate(length(max = 100))]
    pub tag_pks_overwrite: Option<Vec<i64>>,
    pub removed_tag_pks: Option<Vec<i64>>,
    #[validate(length(max = 100))]
    pub added_tag_pks: Option<Vec<i64>>,
    #[validate(length(max = 100), custom(function = "validate_tags"))]
    pub added_tags: Option<Vec<String>>,
    #[validate(url)]
    pub data_url: Option<String>,
    #[validate(url)]
    pub source_url: Option<String>,
    #[validate(length(max = 300))]
    pub title: Option<String>,
    pub is_public: Option<bool>,
    pub public_edit: Option<bool>,
    #[validate(length(max = 30000))]
    pub description: Option<String>,
    #[validate(length(max = 50))]
    pub group_access_overwrite: Option<Vec<GroupAccessDefinition>>,
    #[validate(length(max = 50))]
    pub added_group_access: Option<Vec<GroupAccessDefinition>>,
    pub removed_group_access: Option<Vec<i64>>,
}

pub async fn edit_post_handler(
    mut request: EditPostRequest,
    post_pk: i64,
    user: User,
) -> Result<impl Reply, Rejection> {
    request.validate().map_err(|e| {
        warp::reject::custom(Error::InvalidRequestInputError(format!(
            "Validation failed for EditPostRequest: {e}"
        )))
    })?;

    dedup_vec_optional(&mut request.tags_overwrite);
    dedup_vec_optional(&mut request.tag_pks_overwrite);
    dedup_vec_optional(&mut request.removed_tag_pks);
    dedup_vec_optional(&mut request.added_tag_pks);
    dedup_vec_optional(&mut request.added_tags);
    dedup_vec_optional(&mut request.group_access_overwrite);
    dedup_vec_optional(&mut request.added_group_access);
    dedup_vec_optional(&mut request.removed_group_access);
    dedup_vecs_optional(&mut request.added_tag_pks, &request.tag_pks_overwrite);
    dedup_vecs_optional(&mut request.added_tags, &request.tags_overwrite);
    dedup_vecs_optional(
        &mut request.added_group_access,
        &request.group_access_overwrite,
    );

    let mut connection = acquire_db_connection().await?;

    let (post_detailed, apply_auto_tags_task) =
        run_serializable_transaction(&mut connection, async |connection| {
            let (updated_post, _, apply_auto_tags_task) =
                update_post(post_pk, &user, request.clone(), connection).await?;
            Ok((
                load_post_detailed(updated_post, Some(&user), connection).await?,
                apply_auto_tags_task,
            ))
        })
        .await?;

    if let Some(apply_auto_tags_task) = apply_auto_tags_task {
        spawn_apply_auto_tags_task(apply_auto_tags_task);
    }

    Ok(warp::reply::json(&post_detailed))
}

pub async fn update_post(
    post_pk: i64,
    user: &User,
    mut request: EditPostRequest,
    connection: &mut AsyncPgConnection,
) -> Result<(Post, bool, Option<ApplyAutoTagsTask>), TransactionRuntimeError> {
    let curr_post = perms::load_post_secured(post_pk, connection, Some(user))
        .await?
        .post;
    let EditPermissions {
        is_editable,
        can_manage_access,
    } = curr_post
        .get_edit_permissions(Some(user), connection)
        .await?;
    if !is_editable {
        return Err(TransactionRuntimeError::Rollback(
            Error::InaccessibleObjectError(post_pk),
        ));
    }

    let public = request.is_public.unwrap_or(curr_post.public);
    let public_edit = request.public_edit.unwrap_or(curr_post.public_edit);
    if public != curr_post.public || public_edit != curr_post.public_edit {
        if !can_manage_access {
            return Err(Error::InaccessibleObjectError(post_pk).into());
        }
        super::validate_post_visibility(public, public_edit)?;
    }

    let previous_tags = handle_object_tag_update!(
        post_pk,
        PostTag,
        post_tag,
        fk_post,
        request.tags_overwrite,
        request.tag_pks_overwrite,
        request.added_tags,
        request.added_tag_pks,
        request.removed_tag_pks,
        connection,
        &user
    );

    let previous_group_access = handle_object_group_access_update!(
        post_pk,
        PostGroupAccess,
        post_group_access,
        fk_post,
        request.group_access_overwrite,
        request.added_group_access,
        request.removed_group_access,
        can_manage_access,
        &user,
        connection
    );

    let update = PostUpdateOptional {
        data_url: request.data_url.clone(),
        source_url: request.source_url.clone(),
        title: request.title.clone(),
        public: request.is_public,
        public_edit: request.public_edit,
        description: request.description.clone(),
        edit_timestamp: Utc::now(),
        fk_edit_user: user.pk,
    };

    let update_field_changes = update.get_field_changes(&curr_post);

    if update_field_changes.has_changes()
        || previous_tags.is_some()
        || previous_group_access.is_some()
    {
        let updated_post = diesel::update(post::table)
            .filter(post::pk.eq(post_pk))
            .set(&update)
            .get_result::<Post>(connection)
            .await?;

        let post_edit_history = diesel::insert_into(post_edit_history::table)
            .values(NewPostEditHistory {
                fk_post: curr_post.pk,
                fk_edit_user: curr_post.fk_edit_user,
                edit_timestamp: curr_post.edit_timestamp,
                data_url_changed: update_field_changes.data_url_changed,
                data_url: curr_post.data_url,
                source_url_changed: update_field_changes.source_url_changed,
                source_url: curr_post.source_url,
                title_changed: update_field_changes.title_changed,
                title: curr_post.title,
                public_changed: update_field_changes.public_changed,
                public: curr_post.public,
                public_edit_changed: update_field_changes.public_edit_changed,
                public_edit: curr_post.public_edit,
                description_changed: update_field_changes.description_changed,
                description: curr_post.description,
                tags_changed: previous_tags.is_some(),
                group_access_changed: previous_group_access.is_some(),
            })
            .get_result::<PostEditHistory>(connection)
            .await?;

        if let Some(previous_tags) = previous_tags
            && !previous_tags.is_empty()
        {
            diesel::insert_into(post_edit_history_tag::table)
                .values(
                    previous_tags
                        .iter()
                        .map(|tag_usage| PostEditHistoryTag {
                            fk_post_edit_history: post_edit_history.pk,
                            fk_tag: tag_usage.tag.pk,
                            auto_matched: tag_usage.auto_matched,
                        })
                        .collect::<Vec<_>>(),
                )
                .execute(connection)
                .await?;
        }

        if let Some(previous_group_access) = previous_group_access
            && !previous_group_access.is_empty()
        {
            diesel::insert_into(post_edit_history_group_access::table)
                .values(
                    previous_group_access
                        .iter()
                        .map(|group_access| PostEditHistoryGroupAccess {
                            fk_post_edit_history: post_edit_history.pk,
                            fk_granted_group: group_access.fk_granted_group,
                            write: group_access.write,
                            fk_granted_by: group_access.fk_granted_by,
                            creation_timestamp: group_access.creation_timestamp,
                        })
                        .collect::<Vec<_>>(),
                )
                .execute(connection)
                .await?;
        }

        let apply_auto_tags_task = if is_system_user(user) {
            // don't create apply_auto_tags_task for system user changes,
            // also prevents apply_auto_tags_task for creating a task for changes made by itself
            None
        } else {
            Some(create_apply_auto_tags_for_post_task(updated_post.pk, connection).await?)
        };

        Ok((updated_post, true, apply_auto_tags_task))
    } else {
        Ok((curr_post.clone(), false, None))
    }
}

#[derive(Clone, Deserialize, Validate)]
pub struct EditPostCollectionRequest {
    #[validate(length(max = 100), custom(function = "validate_tags"))]
    pub tags_overwrite: Option<Vec<String>>,
    #[validate(length(max = 100))]
    pub tag_pks_overwrite: Option<Vec<i64>>,
    pub removed_tag_pks: Option<Vec<i64>>,
    #[validate(length(max = 100))]
    pub added_tag_pks: Option<Vec<i64>>,
    #[validate(length(max = 100), custom(function = "validate_tags"))]
    pub added_tags: Option<Vec<String>>,
    #[validate(length(min = 1, max = 255), regex(path = *NOT_BLANK_REGEX))]
    pub title: Option<String>,
    pub is_public: Option<bool>,
    pub public_edit: Option<bool>,
    #[validate(length(max = 30000))]
    pub description: Option<String>,
    #[validate(length(max = 50))]
    pub group_access_overwrite: Option<Vec<GroupAccessDefinition>>,
    #[validate(length(max = 50))]
    pub added_group_access: Option<Vec<GroupAccessDefinition>>,
    pub removed_group_access: Option<Vec<i64>>,
    pub poster_object_key: Option<String>,
    #[validate(length(max = 10000))]
    pub post_pks_overwrite: Option<Vec<i64>>,
    #[validate(length(min = 0, max = 1024))]
    pub post_query_overwrite: Option<String>,
    #[validate(length(max = 10000))]
    pub added_post_pks: Option<Vec<i64>>,
    #[validate(length(min = 0, max = 1024))]
    pub added_post_query: Option<String>,
    pub removed_item_pks: Option<Vec<i64>>,
    pub duplicate_mode: Option<PostCollectionDuplicateMode>,
    #[validate(length(max = 1024))]
    pub post_query_constriction: Option<String>,
    pub post_query_access_filter: Option<AccessFilter>,
}

/// Changes the behaviour of adding duplicate posts to collections for the edit_post_collection_handler
///
/// `ignore`: Ignores the existence of duplicates and simply adds all specified posts
/// `skip`: Skips duplicates and only adds posts that aren't already contained in the collection
/// `reject`: Rejects the request with error_code 400018 if duplicates are detected for the specified posts
///
/// Input is expected to be lower case, default behaviour is `ignore`.
#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PostCollectionDuplicateMode {
    Ignore,
    Skip,
    Reject,
}

pub async fn edit_post_collection_handler(
    mut request: EditPostCollectionRequest,
    post_collection_pk: i64,
    user: User,
) -> Result<impl Reply, Rejection> {
    request.validate().map_err(|e| {
        warp::reject::custom(Error::InvalidRequestInputError(format!(
            "Validation failed for EditPostCollectionRequest: {e}"
        )))
    })?;

    dedup_vec_optional(&mut request.tags_overwrite);
    dedup_vec_optional(&mut request.tag_pks_overwrite);
    dedup_vec_optional(&mut request.removed_tag_pks);
    dedup_vec_optional(&mut request.added_tag_pks);
    dedup_vec_optional(&mut request.added_tags);
    dedup_vec_optional(&mut request.group_access_overwrite);
    dedup_vec_optional(&mut request.added_group_access);
    dedup_vec_optional(&mut request.removed_group_access);
    dedup_vecs_optional(&mut request.added_tag_pks, &request.tag_pks_overwrite);
    dedup_vecs_optional(&mut request.added_tags, &request.tags_overwrite);
    dedup_vecs_optional(
        &mut request.added_group_access,
        &request.group_access_overwrite,
    );

    let mut connection = acquire_db_connection().await?;

    let (post_collection_detailed, apply_auto_tags_task) =
        run_serializable_transaction(&mut connection, async |connection| {
            let (updated_post_collection, _, apply_auto_tags_task) =
                update_post_collection(post_collection_pk, &user, request.clone(), connection)
                    .await?;
            Ok((
                load_post_collection_detailed(updated_post_collection, Some(&user), connection)
                    .await?,
                apply_auto_tags_task,
            ))
        })
        .await?;

    if let Some(apply_auto_tags_task) = apply_auto_tags_task {
        spawn_apply_auto_tags_task(apply_auto_tags_task);
    }

    Ok(warp::reply::json(&post_collection_detailed))
}

pub async fn update_post_collection(
    post_collection_pk: i64,
    user: &User,
    mut request: EditPostCollectionRequest,
    connection: &mut AsyncPgConnection,
) -> Result<(PostCollection, bool, Option<ApplyAutoTagsTask>), TransactionRuntimeError> {
    let curr_post_collection =
        perms::load_post_collection_secured(post_collection_pk, connection, Some(user))
            .await?
            .post_collection;
    let EditPermissions {
        is_editable,
        can_manage_access,
    } = curr_post_collection
        .get_edit_permissions(Some(user), connection)
        .await?;
    if !is_editable {
        return Err(TransactionRuntimeError::Rollback(
            Error::InaccessibleObjectError(post_collection_pk),
        ));
    }

    if let Some(ref added_post_pks) = request.added_post_pks {
        report_inaccessible_post_pks(added_post_pks, user, connection).await?
    }

    if let Some(ref post_pks) = request.post_pks_overwrite {
        report_inaccessible_post_pks(post_pks, user, connection).await?;
    }

    let public = request.is_public.unwrap_or(curr_post_collection.public);
    let public_edit = request
        .public_edit
        .unwrap_or(curr_post_collection.public_edit);
    if public != curr_post_collection.public || public_edit != curr_post_collection.public_edit {
        if !can_manage_access {
            return Err(Error::InaccessibleObjectError(post_collection_pk).into());
        }
        super::validate_post_visibility(public, public_edit)?;
    }

    if let Some(ref poster_object_key) = request.poster_object_key
        && !poster_object_key.trim().is_empty()
    {
        s3_object::table
            .filter(
                s3_object::object_key
                    .eq(poster_object_key)
                    .and(s3_object::object_type.eq(ObjectType::Original)),
            )
            .first::<S3Object>(connection)
            .await
            .optional()?
            .ok_or_else(|| Error::InvalidEntityReferenceError(poster_object_key.clone()))?;
    }

    let previous_tags = handle_object_tag_update!(
        post_collection_pk,
        PostCollectionTag,
        post_collection_tag,
        fk_post_collection,
        request.tags_overwrite,
        request.tag_pks_overwrite,
        request.added_tags,
        request.added_tag_pks,
        request.removed_tag_pks,
        connection,
        &user
    );

    let previous_group_access = handle_object_group_access_update!(
        post_collection_pk,
        PostCollectionGroupAccess,
        post_collection_group_access,
        fk_post_collection,
        request.group_access_overwrite,
        request.added_group_access,
        request.removed_group_access,
        can_manage_access,
        &user,
        connection
    );

    let mut items_changed = false;

    if request.post_pks_overwrite.is_some() || request.post_query_overwrite.is_some() {
        items_changed = true;
        diesel::delete(post_collection_item::table)
            .filter(post_collection_item::fk_post_collection.eq(post_collection_pk))
            .execute(connection)
            .await?;

        if let Some(ref post_pks_overwrite) = request.post_pks_overwrite {
            match request.added_post_pks {
                Some(ref mut added_post_pks) => {
                    added_post_pks.append(&mut post_pks_overwrite.clone())
                }
                None => request.added_post_pks = Some(post_pks_overwrite.clone()),
            }
        }
        if let Some(ref post_query_overwrite) = request.post_query_overwrite {
            match request.added_post_query {
                Some(_) => {
                    let found_posts = query::find_all_posts(
                        post_query_overwrite.clone(),
                        request.post_query_constriction.clone(),
                        request.post_query_access_filter,
                        &Some(user.clone()),
                    )
                    .await?;
                    let mut found_post_pks = found_posts
                        .iter()
                        .map(|post_query_object| post_query_object.pk)
                        .collect::<Vec<_>>();
                    match request.added_post_pks {
                        Some(ref mut added_post_pks) => added_post_pks.append(&mut found_post_pks),
                        None => request.added_post_pks = Some(found_post_pks),
                    }
                }
                None => request.added_post_query = Some(post_query_overwrite.clone()),
            }
        }
    }

    if let Some(ref added_post_query) = request.added_post_query {
        let found_posts = query::find_all_posts(
            added_post_query.clone(),
            request.post_query_constriction.clone(),
            request.post_query_access_filter,
            &Some(user.clone()),
        )
        .await?;
        let mut found_post_pks = found_posts
            .iter()
            .map(|post_query_object| post_query_object.pk)
            .collect::<Vec<_>>();
        match request.added_post_pks {
            Some(ref mut added_post_pks) => added_post_pks.append(&mut found_post_pks),
            None => request.added_post_pks = Some(found_post_pks),
        }
    }

    if let Some(ref mut added_post_pks) = request.added_post_pks
        && !added_post_pks.is_empty()
    {
        match request.duplicate_mode {
            Some(PostCollectionDuplicateMode::Ignore) | None => {}
            Some(PostCollectionDuplicateMode::Reject) | Some(PostCollectionDuplicateMode::Skip) => {
                let duplicate_posts = post_collection_item::table
                    .select(post_collection_item::fk_post)
                    .filter(
                        post_collection_item::fk_post_collection
                            .eq(post_collection_pk)
                            .and(post_collection_item::fk_post.eq_any(&*added_post_pks)),
                    )
                    .get_results::<i64>(connection)
                    .await?;

                if request.duplicate_mode == Some(PostCollectionDuplicateMode::Reject)
                    && !duplicate_posts.is_empty()
                {
                    return Err(TransactionRuntimeError::Rollback(
                        Error::DuplicatePostCollectionItemError(
                            post_collection_pk,
                            duplicate_posts,
                        ),
                    ));
                } else {
                    added_post_pks.retain(|pk| !duplicate_posts.contains(pk));
                }
            }
        }

        let found_ordinal = post_collection_item::table
            .select(dsl::max(post_collection_item::ordinal))
            .filter(post_collection_item::fk_post_collection.eq(post_collection_pk))
            .first::<Option<i32>>(connection)
            .await
            .optional()?;
        let current_ordinal = match found_ordinal {
            Some(Some(ordinal)) => ordinal + 1,
            _ => 0,
        };

        let post_collection_items = added_post_pks
            .iter()
            .enumerate()
            .map(|(idx, post_pk)| NewPostCollectionItem {
                fk_post: *post_pk,
                fk_post_collection: post_collection_pk,
                fk_added_by: user.pk,
                ordinal: current_ordinal + (idx as i32),
            })
            .collect::<Vec<_>>();

        items_changed = true;
        // split items into chunks to avoid hitting the parameter limit
        for item_chunk in post_collection_items.chunks(4096) {
            diesel::insert_into(post_collection_item::table)
                .values(item_chunk)
                .execute(connection)
                .await?;
        }
    }

    if let Some(ref removed_item_pks) = request.removed_item_pks
        && !removed_item_pks.is_empty()
    {
        let removed_items = diesel::delete(post_collection_item::table)
            .filter(post_collection_item::fk_post_collection.eq(post_collection_pk))
            .filter(post_collection_item::pk.eq_any(removed_item_pks))
            .execute(connection)
            .await?;
        items_changed |= removed_items > 0;

        // close resulting gaps in the ordinal sequence
        diesel::sql_query(r#"
                    UPDATE post_collection_item
                    SET ordinal = post_collection_items_enumerated.row_idx - 1
                    FROM (
                        SELECT pk, row_number() OVER(ORDER BY ordinal) as row_idx
                        FROM post_collection_item
                        WHERE fk_post_collection = $1
                    ) AS post_collection_items_enumerated
                    WHERE fk_post_collection = $1 AND post_collection_item.pk = post_collection_items_enumerated.pk
                "#)
            .bind::<BigInt, _>(post_collection_pk)
            .execute(connection)
            .await?;
    }

    if request
        .added_post_pks
        .as_ref()
        .map(|v| !v.is_empty())
        .unwrap_or(false)
    {
        let post_collection_item_count = post_collection_item::table
            .filter(post_collection_item::fk_post_collection.eq(post_collection_pk))
            .count()
            .get_result::<i64>(connection)
            .await?;

        if post_collection_item_count > 10000 {
            return Err(TransactionRuntimeError::Rollback(
                Error::TooManyResultsError(post_collection_item_count as u32, 10000),
            ));
        }
    }

    let mut poster_object_key = request.poster_object_key.clone();
    if items_changed
        && poster_object_key.is_none()
        && (request
            .added_post_pks
            .as_ref()
            .map(|v| !v.is_empty())
            .unwrap_or(false)
            || request
                .removed_item_pks
                .as_ref()
                .map(|v| !v.is_empty())
                .unwrap_or(false))
    {
        let poster_object =
            load_post_collection_poster_object(post_collection_pk, connection).await?;
        poster_object_key = poster_object.map(|o| o.object_key);
    }

    let update = PostCollectionUpdateOptional {
        title: request.title.clone(),
        public: request.is_public,
        public_edit: request.public_edit,
        poster_object_key,
        description: request.description.clone(),
        edit_timestamp: Utc::now(),
        fk_edit_user: user.pk,
    };

    let update_field_changes = update.get_field_changes(&curr_post_collection);

    if update_field_changes.has_changes()
        || previous_tags.is_some()
        || previous_group_access.is_some()
    {
        let updated_post_collection = diesel::update(post_collection::table)
            .filter(post_collection::pk.eq(post_collection_pk))
            .set(&update)
            .get_result::<PostCollection>(connection)
            .await?;

        let post_collection_edit_history = diesel::insert_into(post_collection_edit_history::table)
            .values(NewPostCollectionEditHistory {
                fk_post_collection: curr_post_collection.pk,
                fk_edit_user: curr_post_collection.fk_edit_user,
                edit_timestamp: curr_post_collection.edit_timestamp,
                title_changed: update_field_changes.title_changed,
                title: curr_post_collection.title,
                public_changed: update_field_changes.public_changed,
                public: curr_post_collection.public,
                public_edit_changed: update_field_changes.public_edit_changed,
                public_edit: curr_post_collection.public_edit,
                description_changed: update_field_changes.description_changed,
                description: curr_post_collection.description,
                poster_object_key_changed: update_field_changes.poster_object_key_changed,
                poster_object_key: curr_post_collection.poster_object_key,
                tags_changed: previous_tags.is_some(),
                group_access_changed: previous_group_access.is_some(),
            })
            .get_result::<PostCollectionEditHistory>(connection)
            .await?;

        if let Some(previous_tags) = previous_tags
            && !previous_tags.is_empty()
        {
            diesel::insert_into(post_collection_edit_history_tag::table)
                .values(
                    previous_tags
                        .iter()
                        .map(|tag_usage| PostCollectionEditHistoryTag {
                            fk_post_collection_edit_history: post_collection_edit_history.pk,
                            fk_tag: tag_usage.tag.pk,
                            auto_matched: tag_usage.auto_matched,
                        })
                        .collect::<Vec<_>>(),
                )
                .execute(connection)
                .await?;
        }

        if let Some(previous_group_access) = previous_group_access
            && !previous_group_access.is_empty()
        {
            diesel::insert_into(post_collection_edit_history_group_access::table)
                .values(
                    previous_group_access
                        .iter()
                        .map(|group_access| PostCollectionEditHistoryGroupAccess {
                            fk_post_collection_edit_history: post_collection_edit_history.pk,
                            fk_granted_group: group_access.fk_granted_group,
                            write: group_access.write,
                            fk_granted_by: group_access.fk_granted_by,
                            creation_timestamp: group_access.creation_timestamp,
                        })
                        .collect::<Vec<_>>(),
                )
                .execute(connection)
                .await?;
        }

        let apply_auto_tags_task = if is_system_user(user) {
            // don't create apply_auto_tags_task for system user changes,
            // also prevents apply_auto_tags_task for creating a task for changes made by itself
            None
        } else {
            Some(
                create_apply_auto_tags_for_collection_task(updated_post_collection.pk, connection)
                    .await?,
            )
        };

        Ok((updated_post_collection, true, apply_auto_tags_task))
    } else if items_changed {
        let apply_auto_tags_task = if is_system_user(user) {
            // don't create apply_auto_tags_task for system user changes,
            // also prevents apply_auto_tags_task for creating a task for changes made by itself
            None
        } else {
            Some(
                create_apply_auto_tags_for_collection_task(curr_post_collection.pk, connection)
                    .await?,
            )
        };
        Ok((curr_post_collection.clone(), true, apply_auto_tags_task))
    } else {
        Ok((curr_post_collection.clone(), false, None))
    }
}
