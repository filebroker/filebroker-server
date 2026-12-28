use std::collections::HashSet;

use diesel::sql_types::Bool;
use diesel::{
    IntoSql, JoinOnDsl, NullableExpressionMethods, QueryDsl, Table,
    dsl::{exists, not},
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use warp::{Rejection, Reply};

use crate::{
    acquire_db_connection,
    diesel::{BoolExpressionMethods, ExpressionMethods, OptionalExtension},
    error::Error,
    model::{
        Broker, Post, PostCollection, PostCollectionItem, S3Object, S3ObjectMetadata, User,
        UserGroup, UserPublic,
    },
    query::{
        QueryParameters,
        share_link::{ShareLinkJoined, ShareTarget},
    },
    schema::{
        self, broker, broker_access, post, post_collection, post_collection_group_access,
        post_collection_item, post_group_access, registered_user, s3_object, s3_object_metadata,
        user_group, user_group_membership,
    },
};

pub fn append_secure_query_condition(
    where_expressions: &mut Vec<String>,
    ctes: &mut Vec<String>,
    user: &Option<User>,
    query_parameters: &QueryParameters,
) {
    let cond = (query_parameters.get_secure_query_condition)(user.as_ref(), query_parameters, ctes);
    if let Some(cond) = cond {
        where_expressions.push(cond);
    }
}

pub fn get_secure_query_condition_string_post(
    user: Option<&User>,
    query_parameters: &QueryParameters,
    ctes: &mut Vec<String>,
) -> Option<String> {
    get_secure_query_condition_string(
        user,
        query_parameters,
        ctes,
        Some(("post", "post_s3_object")),
        None,
    )
}

pub fn get_secure_query_condition_string_collection_item(
    user: Option<&User>,
    query_parameters: &QueryParameters,
    ctes: &mut Vec<String>,
) -> Option<String> {
    get_secure_query_condition_string(
        user,
        query_parameters,
        ctes,
        Some(("post", "post_s3_object")),
        query_parameters
            .share_link
            .as_ref()
            .map(|link| &link.create_user),
    )
}

pub fn get_secure_query_condition_string_collection(
    user: Option<&User>,
    query_parameters: &QueryParameters,
    ctes: &mut Vec<String>,
) -> Option<String> {
    get_secure_query_condition_string(user, query_parameters, ctes, None, None)
}

pub fn get_secure_query_condition_string(
    user: Option<&User>,
    query_parameters: &QueryParameters,
    ctes: &mut Vec<String>,
    broker_access_src_dest: Option<(&str, &str)>,
    share_link_creator: Option<&User>,
) -> Option<String> {
    let base_table_name = query_parameters.base_table_name;
    let access_filter = query_parameters.access_filter;
    if access_filter == AccessFilter::Own {
        return Some(match user {
            Some(user) => format!("{base_table_name}.fk_create_user = {}", user.pk),
            None => String::from("FALSE"),
        });
    }

    let share_link_creator = share_link_creator.filter(|_| !query_parameters.writable_only);
    if ((query_parameters.privileged || user.is_some_and(|user| user.is_admin))
        && access_filter == AccessFilter::All)
        || share_link_creator.is_some_and(|creator| creator.is_admin)
    {
        return None;
    }

    if query_parameters.writable_only && user.is_none() {
        return Some(String::from("FALSE"));
    }

    let public_edit_condition = if query_parameters.writable_only {
        format!("{base_table_name}.public_edit")
    } else {
        String::from("TRUE")
    };
    let group_access_write_condition = if query_parameters.writable_only {
        format!("{base_table_name}_group_access.write")
    } else {
        String::from("TRUE")
    };

    // public posts also count as shared when accessed through a collection share link
    let public_condition = if access_filter == AccessFilter::All || share_link_creator.is_some() {
        format!("({base_table_name}.public AND {public_edit_condition})")
    } else {
        String::from("FALSE")
    };

    // both ownership and group membership are additive for collection share links
    let user_condition = match (user, share_link_creator) {
        (Some(user), Some(creator)) if user.pk != creator.pk => {
            format!("IN ({}, {})", user.pk, creator.pk)
        }
        (Some(user), _) | (None, Some(user)) => format!("= {}", user.pk),
        (None, None) => return Some(public_condition),
    };

    ctes.push(format!(
        r#"member_groups AS (
            SELECT user_group.pk
            FROM user_group
            WHERE user_group.fk_owner {user_condition}

            UNION

            SELECT user_group_membership.fk_group
            FROM user_group_membership
            WHERE user_group_membership.fk_user {user_condition}
                AND NOT user_group_membership.revoked
        )"#
    ));

    // for post collection share links: AccessFilter::Shared includes all items accessible to share creator, as they count as shared through the link,
    // but only includes additional items visible to the current user if they match the access filter;
    // therefore, exclude current user pk from broker access lookup for AccessFilter::Shared
    let broker_user_condition = if access_filter == AccessFilter::All {
        Some(user_condition.clone())
    } else {
        share_link_creator.map(|creator| format!("= {}", creator.pk))
    };
    let broker_admin_condition = if let Some((broker_access_base_table, broker_access_target_table)) =
        broker_access_src_dest
        && let Some(broker_user_condition) = broker_user_condition
    {
        ctes.push(format!(
            r#"admin_groups AS (
                    SELECT user_group.pk
                    FROM user_group
                    WHERE user_group.fk_owner {broker_user_condition}

                    UNION

                    SELECT user_group_membership.fk_group
                    FROM user_group_membership
                    WHERE user_group_membership.fk_user {broker_user_condition}
                    AND NOT user_group_membership.revoked
                    AND user_group_membership.administrator
                )"#
        ));

        ctes.push(format!(
            r#"writable_brokers AS (
                    SELECT broker.pk
                    FROM broker
                    WHERE broker.fk_owner {broker_user_condition}

                    UNION

                    SELECT broker_access.fk_broker
                    FROM broker_access
                    WHERE broker_access.fk_granted_user {broker_user_condition}
                      AND broker_access.write

                    UNION

                    SELECT broker_access.fk_broker
                    FROM broker_access
                    INNER JOIN admin_groups
                        ON admin_groups.pk = broker_access.fk_granted_group
                    WHERE broker_access.write
                )"#
        ));

        if query_parameters
            .encountered_tables
            .contains(broker_access_target_table)
        {
            format!(
                r#"
                    {broker_access_target_table}.fk_broker IN (
                        SELECT pk
                        FROM writable_brokers
                    )
                "#
            )
        } else {
            format!(
                r#"
                    EXISTS (
                        SELECT *
                        FROM writable_brokers
                    )
                    AND EXISTS (
                        SELECT *
                        FROM s3_object
                        INNER JOIN writable_brokers ON writable_brokers.pk = s3_object.fk_broker
                        WHERE s3_object.object_key = {broker_access_base_table}.s3_object
                    )
                "#
            )
        }
    } else {
        String::from("FALSE")
    };

    Some(format!(
        r#"(
            {base_table_name}.fk_create_user {user_condition}
            OR {public_condition}
            OR {broker_admin_condition}
            OR EXISTS (
                SELECT *
                FROM {base_table_name}_group_access
                INNER JOIN member_groups
                    ON member_groups.pk = {base_table_name}_group_access.fk_granted_group
                WHERE {base_table_name}_group_access.fk_{base_table_name} = {base_table_name}.pk
                    AND {group_access_write_condition}
            )
        )"#
    ))
}

macro_rules! get_group_membership_condition {
    ($user_pk:expr) => {
        user_group::fk_owner
            .nullable()
            .eq($user_pk)
            .or(diesel::dsl::exists(
                user_group_membership::table.filter(
                    user_group_membership::fk_group
                        .eq(user_group::pk)
                        .and(user_group_membership::fk_user.nullable().eq($user_pk))
                        .and(diesel::dsl::not(user_group_membership::revoked)),
                ),
            ))
    };
}

pub(crate) use get_group_membership_condition;

macro_rules! get_group_membership_administrator_condition {
    ($user_pk:expr) => {
        crate::schema::user_group::fk_owner
            .nullable()
            .eq($user_pk)
            .or(diesel::dsl::exists(
                crate::schema::user_group_membership::table.filter(
                    crate::schema::user_group_membership::fk_group
                        .eq(crate::schema::user_group::pk)
                        .and(
                            crate::schema::user_group_membership::fk_user
                                .nullable()
                                .eq($user_pk),
                        )
                        .and(not(crate::schema::user_group_membership::revoked))
                        .and(crate::schema::user_group_membership::administrator),
                ),
            ))
    };
}

pub(crate) use get_group_membership_administrator_condition;

macro_rules! get_group_access_condition {
    ($fk:expr, $target:expr, $user_pk:expr, $table:ident) => {
        $fk.eq($target).and(
            $table::fk_granted_group.eq_any(
                user_group::table
                    .select(user_group::pk)
                    .filter(get_group_membership_condition!($user_pk)),
            ),
        )
    };
}

#[allow(unused_imports)]
pub(crate) use get_group_access_condition;

macro_rules! get_group_access_write_condition {
    ($fk:expr, $target:expr, $user_pk:expr, $table:ident) => {
        $fk.eq($target).and($table::write).and(
            $table::fk_granted_group.eq_any(
                user_group::table
                    .select(user_group::pk)
                    .filter(get_group_membership_condition!($user_pk)),
            ),
        )
    };
}

macro_rules! get_broker_access_write_condition {
    ($user_pk:expr) => {
        crate::schema::broker_access::fk_broker
            .eq(crate::schema::broker::pk)
            .and(crate::schema::broker_access::write)
            .and(
                crate::schema::broker_access::fk_granted_user
                    .eq($user_pk)
                    .or(crate::schema::broker_access::fk_granted_group.eq_any(
                        crate::schema::user_group::table
                            .select(crate::schema::user_group::pk)
                            .filter(get_group_membership_administrator_condition!($user_pk))
                            .nullable(),
                    )),
            )
    };
}

pub(crate) use get_broker_access_write_condition;
#[allow(unused_imports)]
pub(crate) use get_group_access_write_condition;

macro_rules! get_broker_write_condition {
    ($user_pk:expr) => {
        crate::schema::broker::fk_owner
            .nullable()
            .eq($user_pk)
            .or(exists(
                crate::schema::broker_access::table
                    .filter(get_broker_access_write_condition!($user_pk)),
            ))
    };
}

pub(crate) use get_broker_write_condition;

macro_rules! get_broker_access_condition {
    ($user_pk:expr) => {
        crate::schema::broker_access::fk_broker
            .eq(crate::schema::broker::pk)
            .and(
                crate::schema::broker_access::public
                    .or(crate::schema::broker_access::fk_granted_user.eq($user_pk))
                    .or(crate::schema::broker_access::fk_granted_group.eq_any(
                        crate::schema::user_group::table
                            .select(crate::schema::user_group::pk)
                            .nullable()
                            .filter(get_group_membership_condition!($user_pk)),
                    )),
            )
    };
}

use crate::query::AccessFilter;
pub(crate) use get_broker_access_condition;

macro_rules! get_post_read_condition {
    ($user_pk:expr, $broker:expr) => {
        post::fk_create_user
            .nullable()
            .eq($user_pk)
            .or(post::public)
            .or(exists(post_group_access::table.filter(
                get_group_access_condition!(
                    post_group_access::fk_post,
                    post::pk,
                    $user_pk,
                    post_group_access
                ),
            )))
            .or($broker.eq_any(
                broker::table
                    .select(broker::pk)
                    .filter(get_broker_write_condition!($user_pk)),
            ))
    };
}

macro_rules! get_post_collection_read_condition {
    ($user_pk:expr) => {
        post_collection::fk_create_user
            .nullable()
            .eq($user_pk)
            .or(post_collection::public)
            .or(exists(post_collection_group_access::table.filter(
                get_group_access_condition!(
                    post_collection_group_access::fk_post_collection,
                    post_collection::pk,
                    $user_pk,
                    post_collection_group_access
                ),
            )))
    };
}

pub struct PostJoined {
    pub post: Post,
    pub create_user: UserPublic,
    pub s3_object: S3Object,
    pub s3_object_metadata: S3ObjectMetadata,
    pub broker: Broker,
    pub edit_user: UserPublic,
}

pub struct PostCollectionJoined {
    pub post_collection: PostCollection,
    pub create_user: UserPublic,
    pub poster_object: Option<S3Object>,
    pub edit_user: UserPublic,
}

pub struct PostCollectionItemJoined {
    pub post_collection_item: PostCollectionItem,
    pub added_by: UserPublic,
    pub post: PostJoined,
    pub post_collection: PostCollectionJoined,
}

pub(crate) async fn check_share_target_access(
    target: ShareTarget,
    user: &User,
    connection: &mut AsyncPgConnection,
) -> Result<(), Error> {
    if user.is_banned {
        return Err(Error::UserBannedError);
    }
    let user_pk = Some(user.pk);
    let (pk, allowed) = match target {
        ShareTarget::Post(pk) => {
            let readable = post::table
                .inner_join(s3_object::table)
                .filter(post::pk.eq(pk))
                .filter(
                    user.is_admin
                        .into_sql::<Bool>()
                        .or(get_post_read_condition!(&user_pk, s3_object::fk_broker)),
                );

            (
                pk,
                diesel::select(exists(readable))
                    .get_result::<bool>(connection)
                    .await?,
            )
        }
        ShareTarget::Collection(pk) => {
            let readable = post_collection::table
                .filter(post_collection::pk.eq(pk))
                .filter(
                    user.is_admin
                        .into_sql::<Bool>()
                        .or(get_post_collection_read_condition!(&user_pk)),
                );

            (
                pk,
                diesel::select(exists(readable))
                    .get_result::<bool>(connection)
                    .await?,
            )
        }
    };
    if allowed {
        Ok(())
    } else {
        Err(Error::InaccessibleObjectError(pk))
    }
}

pub(crate) async fn filter_posts_readable_in_collection(
    connection: &mut AsyncPgConnection,
    user: &User,
    post_collection_pk: i64,
    post_pks: &[i64],
) -> Result<Vec<i64>, Error> {
    let user_pk = Some(user.pk);
    Ok(post_collection_item::table
        .inner_join(post::table.inner_join(s3_object::table))
        .select(post_collection_item::fk_post)
        .filter(post_collection_item::fk_post_collection.eq(post_collection_pk))
        .filter(post_collection_item::fk_post.eq_any(post_pks))
        .filter(
            user.is_admin
                .into_sql::<Bool>()
                .or(get_post_read_condition!(&user_pk, s3_object::fk_broker)),
        )
        .distinct()
        .load(connection)
        .await?)
}

pub async fn load_post_secured(
    post_pk: i64,
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
) -> Result<PostJoined, Error> {
    let user_pk = user.map(|u| u.pk);
    let (create_user, edit_user, post_object_broker) = diesel::alias!(
        schema::registered_user as create_user,
        schema::registered_user as edit_user,
        schema::broker as post_object_broker,
    );
    post::table
        .inner_join(create_user.on(post::fk_create_user.eq(create_user.field(registered_user::pk))))
        .inner_join(s3_object::table)
        .inner_join(
            s3_object_metadata::table.on(s3_object::object_key.eq(s3_object_metadata::object_key)),
        )
        .inner_join(
            post_object_broker.on(post_object_broker
                .field(broker::pk)
                .eq(s3_object::fk_broker)),
        )
        .inner_join(edit_user.on(post::fk_edit_user.eq(edit_user.field(registered_user::pk))))
        .filter(
            post::pk.eq(post_pk).and(
                user.map(|u| u.is_admin)
                    .unwrap_or(false)
                    .into_sql::<Bool>()
                    .or(get_post_read_condition!(&user_pk, s3_object::fk_broker)),
            ),
        )
        .get_result::<(
            Post,
            UserPublic,
            S3Object,
            S3ObjectMetadata,
            Broker,
            UserPublic,
        )>(connection)
        .await
        .optional()?
        .ok_or(Error::InaccessibleObjectError(post_pk))
        .map(|tuple| PostJoined {
            post: tuple.0,
            create_user: tuple.1,
            s3_object: tuple.2,
            s3_object_metadata: tuple.3,
            broker: tuple.4,
            edit_user: tuple.5,
        })
}

pub async fn load_post_collection_item_secured(
    post_collection_pk: i64,
    post_collection_item_pk: i64,
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    share_link: Option<&ShareLinkJoined>,
) -> Result<PostCollectionItemJoined, Error> {
    let user_pk = user.map(|u| u.pk);
    let creator = share_link
        .filter(|link| link.is_for_collection(post_collection_pk))
        .map(|link| &link.create_user);
    let creator_pk = creator.map(|u| u.pk);
    let (
        added_by_user,
        post_create_user,
        post_edit_user,
        post_collection_create_user,
        post_collection_edit_user,
    ) = diesel::alias!(
        schema::registered_user as added_by_user,
        schema::registered_user as post_create_user,
        schema::registered_user as post_edit_user,
        schema::registered_user as post_collection_create_user,
        schema::registered_user as post_collection_edit_user,
    );
    let (post_s3_object, post_collection_poster_object, post_object_broker) = diesel::alias!(
        schema::s3_object as post_s3_object,
        schema::s3_object as post_collection_poster_object,
        schema::broker as post_object_broker,
    );
    post_collection_item::table
        .inner_join(
            added_by_user
                .on(post_collection_item::fk_added_by.eq(added_by_user.field(registered_user::pk))),
        )
        .inner_join(post::table.on(post_collection_item::fk_post.eq(post::pk)))
        .inner_join(
            post_create_user
                .on(post::fk_create_user.eq(post_create_user.field(registered_user::pk))),
        )
        .inner_join(
            post_edit_user.on(post::fk_edit_user.eq(post_edit_user.field(registered_user::pk))),
        )
        .inner_join(
            post_s3_object.on(post::s3_object.eq(post_s3_object.field(s3_object::object_key))),
        )
        .inner_join(
            post_collection::table
                .on(post_collection_item::fk_post_collection.eq(post_collection::pk)),
        )
        .inner_join(
            post_collection_create_user.on(post_collection::fk_create_user
                .eq(post_collection_create_user.field(registered_user::pk))),
        )
        .inner_join(post_collection_edit_user.on(
            post_collection::fk_edit_user.eq(post_collection_edit_user.field(registered_user::pk)),
        ))
        .left_join(
            post_collection_poster_object.on(post_collection::poster_object_key.eq(
                post_collection_poster_object
                    .field(s3_object::object_key)
                    .nullable(),
            )),
        )
        .inner_join(
            s3_object_metadata::table.on(post_s3_object
                .field(s3_object::object_key)
                .eq(s3_object_metadata::object_key)),
        )
        .inner_join(
            post_object_broker.on(post_object_broker
                .field(broker::pk)
                .eq(post_s3_object.field(s3_object::fk_broker))),
        )
        .filter(
            post_collection_item::pk
                .eq(post_collection_item_pk)
                .and(post_collection::pk.eq(post_collection_pk))
                .and(
                    (user.is_some_and(|u| u.is_admin) || creator.is_some_and(|u| u.is_admin))
                        .into_sql::<Bool>()
                        .or(get_post_read_condition!(
                            &user_pk,
                            post_s3_object.field(s3_object::fk_broker)
                        ))
                        .or(creator
                            .is_some()
                            .into_sql::<Bool>()
                            .and(get_post_read_condition!(
                                &creator_pk,
                                post_s3_object.field(s3_object::fk_broker)
                            ))),
                )
                .and(
                    // resolve_share_link already verified the creator's collection access.
                    (user.is_some_and(|u| u.is_admin) || creator.is_some())
                        .into_sql::<Bool>()
                        .or(get_post_collection_read_condition!(&user_pk)),
                ),
        )
        .get_result::<(
            PostCollectionItem,
            UserPublic,
            Post,
            UserPublic,
            UserPublic,
            S3Object,
            PostCollection,
            UserPublic,
            UserPublic,
            Option<S3Object>,
            S3ObjectMetadata,
            Broker,
        )>(connection)
        .await
        .optional()?
        .ok_or(Error::InaccessibleObjectError(post_collection_item_pk))
        .map(|tuple| PostCollectionItemJoined {
            post_collection_item: tuple.0,
            added_by: tuple.1,
            post: PostJoined {
                post: tuple.2,
                create_user: tuple.3,
                s3_object: tuple.5,
                s3_object_metadata: tuple.10,
                broker: tuple.11,
                edit_user: tuple.4,
            },
            post_collection: PostCollectionJoined {
                post_collection: tuple.6,
                create_user: tuple.7,
                poster_object: tuple.9,
                edit_user: tuple.8,
            },
        })
}

pub async fn load_posts_secured(
    post_pks: &[i64],
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
) -> Result<Vec<PostJoined>, Error> {
    load_posts_secured_with_share_link(post_pks, connection, user, &[]).await
}

pub(crate) async fn load_posts_secured_with_share_link(
    post_pks: &[i64],
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    shared_pks: &[i64],
) -> Result<Vec<PostJoined>, Error> {
    let user_pk = user.map(|u| u.pk);
    let (create_user, edit_user, post_object_broker) = diesel::alias!(
        schema::registered_user as create_user,
        schema::registered_user as edit_user,
        schema::broker as post_object_broker,
    );
    let results = post::table
        .inner_join(create_user.on(post::fk_create_user.eq(create_user.field(registered_user::pk))))
        .inner_join(s3_object::table)
        .inner_join(
            s3_object_metadata::table.on(s3_object::object_key.eq(s3_object_metadata::object_key)),
        )
        .inner_join(
            post_object_broker.on(post_object_broker
                .field(broker::pk)
                .eq(s3_object::fk_broker)),
        )
        .inner_join(edit_user.on(post::fk_edit_user.eq(edit_user.field(registered_user::pk))))
        .filter(
            post::pk.eq_any(post_pks).and(
                user.map(|u| u.is_admin)
                    .unwrap_or(false)
                    .into_sql::<Bool>()
                    .or(post::pk.eq_any(shared_pks))
                    .or(get_post_read_condition!(&user_pk, s3_object::fk_broker)),
            ),
        )
        .load::<(
            Post,
            UserPublic,
            S3Object,
            S3ObjectMetadata,
            Broker,
            UserPublic,
        )>(connection)
        .await?;

    let found_pks = results.iter().map(|res| res.0.pk).collect::<HashSet<_>>();
    let missing_pks = post_pks
        .iter()
        .filter(|pk| !found_pks.contains(pk))
        .cloned()
        .collect::<Vec<_>>();
    if missing_pks.is_empty() {
        Ok(results
            .into_iter()
            .map(|tuple| PostJoined {
                post: tuple.0,
                create_user: tuple.1,
                s3_object: tuple.2,
                s3_object_metadata: tuple.3,
                broker: tuple.4,
                edit_user: tuple.5,
            })
            .collect::<Vec<_>>())
    } else {
        Err(Error::InaccessibleObjectsError(missing_pks))
    }
}

pub async fn load_post_collection_secured(
    post_collection_pk: i64,
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
) -> Result<PostCollectionJoined, Error> {
    let user_pk = user.map(|u| u.pk);
    let (create_user, edit_user) = diesel::alias!(
        schema::registered_user as create_user,
        schema::registered_user as edit_user,
    );
    post_collection::table
        .inner_join(
            create_user
                .on(post_collection::fk_create_user.eq(create_user.field(registered_user::pk))),
        )
        .left_join(s3_object::table)
        .inner_join(
            edit_user.on(post_collection::fk_edit_user.eq(edit_user.field(registered_user::pk))),
        )
        .filter(
            post_collection::pk.eq(post_collection_pk).and(
                user.map(|u| u.is_admin)
                    .unwrap_or(false)
                    .into_sql::<Bool>()
                    .or(get_post_collection_read_condition!(&user_pk)),
            ),
        )
        .get_result::<(PostCollection, UserPublic, Option<S3Object>, UserPublic)>(connection)
        .await
        .optional()?
        .ok_or(Error::InaccessibleObjectError(post_collection_pk))
        .map(|tuple| PostCollectionJoined {
            post_collection: tuple.0,
            create_user: tuple.1,
            poster_object: tuple.2,
            edit_user: tuple.3,
        })
}

pub struct PostJoinedS3Object {
    pub post: Post,
    pub create_user: UserPublic,
    pub s3_object: S3Object,
    pub s3_object_metadata: S3ObjectMetadata,
    pub edit_user: UserPublic,
}

pub async fn load_s3_object_posts(
    s3_object_key: &str,
    user: Option<&User>,
    connection: &mut AsyncPgConnection,
) -> Result<Vec<PostJoinedS3Object>, Error> {
    let user_pk = user.map(|u| u.pk);
    let (create_user, edit_user) = diesel::alias!(
        schema::registered_user as create_user,
        schema::registered_user as edit_user,
    );
    post::table
        .inner_join(create_user.on(post::fk_create_user.eq(create_user.field(registered_user::pk))))
        .inner_join(s3_object::table)
        .inner_join(
            s3_object_metadata::table.on(s3_object::object_key.eq(s3_object_metadata::object_key)),
        )
        .inner_join(edit_user.on(post::fk_edit_user.eq(edit_user.field(registered_user::pk))))
        .filter(
            post::s3_object.eq(s3_object_key).and(
                user.map(|u| u.is_admin)
                    .unwrap_or(false)
                    .into_sql::<Bool>()
                    .or(get_post_read_condition!(&user_pk, s3_object::fk_broker)),
            ),
        )
        .load::<(Post, UserPublic, S3Object, S3ObjectMetadata, UserPublic)>(connection)
        .await
        .map_err(Error::from)
        .map(|tuples| {
            tuples
                .into_iter()
                .map(|tuple| PostJoinedS3Object {
                    post: tuple.0,
                    create_user: tuple.1,
                    s3_object: tuple.2,
                    s3_object_metadata: tuple.3,
                    edit_user: tuple.4,
                })
                .collect::<Vec<_>>()
        })
}

pub async fn load_broker_access_secured(
    broker_pk: i64,
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
) -> Result<Broker, Error> {
    let user_pk = user.map(|u| u.pk);
    broker::table
        .filter(
            broker::pk
                .eq(broker_pk)
                .and(broker::fk_owner.nullable().eq(&user_pk).or(exists(
                    broker_access::table.filter(get_broker_access_condition!(&user_pk)),
                ))),
        )
        .get_result::<Broker>(connection)
        .await
        .optional()?
        .ok_or(Error::InaccessibleObjectError(broker_pk))
}

pub async fn get_available_brokers_secured(
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
) -> Result<Vec<Broker>, Error> {
    let user_pk = user.map(|u| u.pk);
    broker::table
        .filter(broker::fk_owner.nullable().eq(&user_pk).or(exists(
            broker_access::table.filter(get_broker_access_condition!(&user_pk)),
        )))
        .load::<Broker>(connection)
        .await
        .map_err(Error::from)
}

pub async fn load_user_group_secured(
    user_group_pk: i64,
    user: Option<&User>,
    connection: &mut AsyncPgConnection,
) -> Result<UserGroup, Error> {
    let user_pk = user.map(|u| u.pk);
    user_group::table
        .filter(
            user_group::pk.eq(user_group_pk).and(
                user.map(|u| u.is_admin)
                    .unwrap_or(false)
                    .into_sql::<Bool>()
                    .or(user_group::public)
                    .or(get_group_membership_condition!(user_pk)),
            ),
        )
        .get_result::<UserGroup>(connection)
        .await
        .optional()?
        .ok_or(Error::InaccessibleObjectError(user_group_pk))
}

pub async fn is_user_group_editable(
    user_group_pk: i64,
    user: Option<&User>,
    connection: &mut AsyncPgConnection,
) -> Result<bool, Error> {
    if user.map(|u| u.is_admin).unwrap_or(false) {
        return Ok(true);
    }
    let user_pk = user.map(|u| u.pk);
    user_group::table
        .filter(
            user_group::pk
                .eq(user_group_pk)
                .and(get_group_membership_administrator_condition!(user_pk)),
        )
        .get_result::<UserGroup>(connection)
        .await
        .optional()
        .map_err(Error::from)
        .map(|result| result.is_some())
}

pub async fn get_current_user_groups(
    connection: &mut AsyncPgConnection,
    user: &User,
) -> Result<Vec<UserGroup>, Error> {
    user_group::table
        .filter(get_group_membership_condition!(user.pk))
        .load::<UserGroup>(connection)
        .await
        .map_err(Error::from)
}

pub async fn is_post_editable(
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    post_pk: i64,
    include_public_edit: bool,
) -> Result<bool, Error> {
    if user.map(|u| u.is_admin).unwrap_or(false) {
        return Ok(true);
    }
    let user_pk = user.map(|user| user.pk);
    let public_edit_condition =
        post::public_edit.and((include_public_edit && user.is_some()).into_sql::<Bool>());
    post::table
        .inner_join(s3_object::table)
        .select(post::table::all_columns())
        .filter(
            post::pk.eq(post_pk).and(
                public_edit_condition
                    .or(post::fk_create_user.nullable().eq(user_pk))
                    .or(exists(post_group_access::table.filter(
                        get_group_access_write_condition!(
                            post_group_access::fk_post,
                            post::pk,
                            &user_pk,
                            post_group_access
                        ),
                    )))
                    .or(s3_object::fk_broker.eq_any(
                        broker::table
                            .select(broker::pk)
                            .filter(get_broker_write_condition!(&user_pk)),
                    )),
            ),
        )
        .get_result::<Post>(connection)
        .await
        .optional()
        .map_err(Error::from)
        .map(|result| result.is_some())
}

pub async fn filter_posts_editable(
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    post_pks: &[i64],
    include_public_edit: bool,
) -> Result<Vec<i64>, Error> {
    let user_pk = user.map(|user| user.pk);
    let public_edit_condition =
        post::public_edit.and((include_public_edit && user.is_some()).into_sql::<Bool>());
    post::table
        .inner_join(s3_object::table)
        .select(post::pk)
        .filter(
            post::pk.eq_any(post_pks).and(
                user.map(|u| u.is_admin)
                    .unwrap_or(false)
                    .into_sql::<Bool>()
                    .or(public_edit_condition
                        .or(post::fk_create_user.nullable().eq(user_pk))
                        .or(exists(post_group_access::table.filter(
                            get_group_access_write_condition!(
                                post_group_access::fk_post,
                                post::pk,
                                &user_pk,
                                post_group_access
                            ),
                        )))
                        .or(s3_object::fk_broker.eq_any(
                            broker::table
                                .select(broker::pk)
                                .filter(get_broker_write_condition!(&user_pk)),
                        ))),
            ),
        )
        .load::<i64>(connection)
        .await
        .map_err(Error::from)
}

pub async fn is_post_deletable(
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    post_pk: i64,
) -> Result<bool, Error> {
    if user.map(|u| u.is_admin).unwrap_or(false) {
        return Ok(true);
    }
    let user_pk = user.map(|user| user.pk);
    post::table
        .left_join(s3_object::table)
        .left_join(broker::table.on(s3_object::fk_broker.eq(broker::pk)))
        .select(post::pk)
        .filter(
            post::pk
                .eq(post_pk)
                .and(post::fk_create_user.nullable().eq(user_pk).or(
                    broker::fk_owner.nullable().eq(user_pk).or(exists(
                        broker_access::table.filter(get_broker_access_write_condition!(user_pk)),
                    )),
                )),
        )
        .get_result::<i64>(connection)
        .await
        .optional()
        .map_err(Error::from)
        .map(|result| result.is_some())
}

pub async fn filter_posts_deletable(
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    post_pks: &[i64],
) -> Result<Vec<i64>, Error> {
    let user_pk = user.map(|user| user.pk);
    post::table
        .left_join(s3_object::table)
        .left_join(broker::table.on(s3_object::fk_broker.eq(broker::pk)))
        .select(post::pk)
        .filter(
            post::pk.eq_any(post_pks).and(
                user.map(|u| u.is_admin)
                    .unwrap_or(false)
                    .into_sql::<Bool>()
                    .or(post::fk_create_user
                        .nullable()
                        .eq(user_pk)
                        .or(broker::fk_owner.nullable().eq(user_pk).or(exists(
                            broker_access::table
                                .filter(get_broker_access_write_condition!(user_pk)),
                        )))),
            ),
        )
        .load::<i64>(connection)
        .await
        .map_err(Error::from)
}

pub async fn is_post_collection_editable(
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    post_collection_pk: i64,
    include_public_edit: bool,
) -> Result<bool, Error> {
    if user.map(|u| u.is_admin).unwrap_or(false) {
        return Ok(true);
    }
    let user_pk = user.map(|user| user.pk);
    let public_edit_condition = post_collection::public_edit
        .and((include_public_edit && user.is_some()).into_sql::<Bool>());
    post_collection::table
        .filter(
            post_collection::pk.eq(post_collection_pk).and(
                public_edit_condition
                    .or(post_collection::fk_create_user.nullable().eq(user_pk))
                    .or(exists(post_collection_group_access::table.filter(
                        get_group_access_write_condition!(
                            post_collection_group_access::fk_post_collection,
                            post_collection::pk,
                            &user_pk,
                            post_collection_group_access
                        ),
                    ))),
            ),
        )
        .get_result::<PostCollection>(connection)
        .await
        .optional()
        .map_err(Error::from)
        .map(|result| result.is_some())
}

pub async fn is_post_collection_deletable(
    connection: &mut AsyncPgConnection,
    user: Option<&User>,
    post_collection_pk: i64,
) -> Result<bool, Error> {
    if user.map(|u| u.is_admin).unwrap_or(false) {
        return Ok(true);
    }
    let user_pk = user.map(|user| user.pk);
    post_collection::table
        .select(post_collection::pk)
        .filter(
            post_collection::pk
                .eq(post_collection_pk)
                .and(post_collection::fk_create_user.nullable().eq(user_pk)),
        )
        .get_result::<i64>(connection)
        .await
        .optional()
        .map_err(Error::from)
        .map(|result| result.is_some())
}

pub async fn get_current_user_groups_handler(user: User) -> Result<impl Reply, Rejection> {
    let mut connection = acquire_db_connection().await?;
    Ok(warp::reply::json(
        &get_current_user_groups(&mut connection, &user).await?,
    ))
}
