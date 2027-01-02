use chrono::{DateTime, Utc};
use diesel::query_builder::{BoxedSelectStatement, QueryId};
use diesel::query_dsl::methods::{OrderDsl, ThenOrderDsl};
use diesel::sql_types::SingleValue;
use diesel::{
    ExpressionMethods, OptionalExtension, PgTextExpressionMethods, QueryDsl, QueryableByName,
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::{cmp, collections::HashMap, str::FromStr, sync::LazyLock};
use tokio::sync::{Semaphore, SemaphorePermit};
use validator::Validate;
use warp::{Rejection, Reply};

use crate::model::{
    PostCollectionFull, PostCollectionItemQueryObject, PostCollectionQueryObject, S3ObjectMetadata,
    UserGroupQueryObject, UserPublic,
};
use crate::perms::{PostCollectionItemJoined, PostCollectionJoined};
use crate::post::{EditPermissions, PostCollectionGroupAccessDetailed};
use crate::util::dedup_vec;
use crate::{
    MAX_DB_CONNECTIONS, acquire_db_connection,
    error::Error,
    model::{PostQueryObject, PostWindowQueryObject, S3Object, Tag, User},
    perms::{self, PostJoined},
    post::{self, PostGroupAccessDetailed},
    run_repeatable_read_transaction,
    schema::tag,
};

use self::{
    compiler::{
        Location, Log,
        ast::{
            AttributeNode, ExpressionNode, ExpressionStatement, FunctionCallNode, ModifierNode,
            Node, PostTagNode, SemanticAnalysisVisitor, StatementNode, VariableNode,
        },
        dict::Scope,
        lexer,
    },
    functions::char_length,
};

pub mod compiler;
pub mod share_link;
pub mod stored;

const DEFAULT_LIMIT_STR: &str = "50";
const MAX_LIMIT: u32 = 100;
const MAX_FULL_LIMIT: u32 = 10000;
const MAX_FULL_LIMIT_STR: &str = "10000";
const MAX_PAGE: u32 = 998; // client pages start at 1 so this corresponds to page 999
pub const MAX_SELECTED_QUERY_TAGS: usize = 10;

macro_rules! report_missing_pks {
    ($tab:ident, $pks:expr, $connection:expr) => {
        $tab::table
            .select($tab::pk)
            .filter($tab::pk.eq_any($pks))
            .load::<i64>($connection)
            .await
            .map(|found_pks| {
                let missing_pks = $pks
                    .iter()
                    .filter(|pk| !found_pks.contains(pk))
                    .collect::<Vec<_>>();
                if missing_pks.is_empty() {
                    Ok(())
                } else {
                    Err(crate::Error::InvalidEntityReferenceError(
                        itertools::Itertools::intersperse(
                            missing_pks.into_iter().map(i64::to_string),
                            String::from(", "),
                        )
                        .collect::<String>(),
                    ))
                }
            })
            .map_err(crate::Error::from)
    };
}

pub(crate) use report_missing_pks;

macro_rules! load_and_report_missing_pks {
    ($return_type:ident, $tab:ident, $pks:expr, $connection:expr) => {{
        let found = $tab::table
            .filter($tab::pk.eq_any($pks))
            .load::<$return_type>($connection)
            .await
            .map_err(crate::Error::from)?;

        let found_pks = found
            .iter()
            .map(|f| f.pk)
            .collect::<std::collections::HashSet<_>>();
        let missing_pks = $pks
            .iter()
            .filter(|pk| !found_pks.contains(pk))
            .collect::<Vec<_>>();
        if missing_pks.is_empty() {
            Ok(found)
        } else {
            Err(crate::Error::InvalidEntityReferenceError(
                itertools::Itertools::intersperse(
                    missing_pks.into_iter().map(i64::to_string),
                    String::from(", "),
                )
                .collect::<String>(),
            ))
        }
    }};
}

use crate::data::{PRESIGNED_GET_EXPIRATION_SECS, create_bucket};
use crate::error::TransactionRuntimeError;
use crate::query::compiler::CompiledQuery;
use crate::query::share_link::{ShareLinkJoined, ShareLinkParams};
use crate::tag::TagUsage;
pub(crate) use load_and_report_missing_pks;

pub static EXPENSIVE_SEARCH_LIMIT: LazyLock<usize> =
    LazyLock::new(|| (*MAX_DB_CONNECTIONS / 10).clamp(1, 4));
pub static SEARCH_LIMIT: LazyLock<usize> = LazyLock::new(|| (*MAX_DB_CONNECTIONS * 2 / 3).max(1));

pub static EXPENSIVE_SEARCH_SEMAPHORE: LazyLock<Semaphore> =
    LazyLock::new(|| Semaphore::new(*EXPENSIVE_SEARCH_LIMIT));
pub static SEARCH_SEMAPHORE: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(*SEARCH_LIMIT));

pub static ENABLE_TAG_CACHE: LazyLock<bool> = LazyLock::new(|| {
    std::env::var("FILEBROKER_ENABLE_TAG_CACHE")
        .map(|val| {
            val.parse::<bool>()
                .expect("FILEBROKER_ENABLE_TAG_CACHE is not a valid boolean")
        })
        .unwrap_or(true)
});

#[derive(Clone, Default, Deserialize, Validate)]
pub struct QueryParametersFilter {
    #[validate(range(min = 1, max = 100))]
    pub limit: Option<u32>,
    #[validate(range(min = 0, max = 1000))]
    pub page: Option<u32>,
    #[validate(length(min = 0, max = 1024))]
    pub query: Option<String>,
    pub include_window: Option<bool>,
    pub share_token: Option<String>,
    pub shuffle: Option<bool>,
    pub writable_only: Option<bool>,
    #[validate(length(max = 1024))]
    pub constriction: Option<String>,
    pub access_filter: Option<AccessFilter>,
}

/// Represents the different access levels for search queries. Each level includes the lower levels,
/// meaning All sees all results the user is allowed to access, Shared sees shared and own
/// results and Own only sees results belonging to the user.
#[derive(Clone, Copy, Debug, Default, Deserialize, diesel::types::Enum, PartialEq, Serialize)]
#[diesel(sql_type = crate::schema::sql_types::AccessFilter)]
#[diesel(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum AccessFilter {
    #[default]
    All,
    Shared,
    Own,
}

#[derive(Clone)]
pub struct QueryParameters {
    pub pagination: Option<QueryBuilderPagination>,
    pub ordering: Vec<Ordering>,
    pub constriction: Option<String>,
    pub variables: HashMap<String, String>,
    pub shuffle: bool,
    pub writable_only: bool,
    pub base_table_name: &'static str,
    pub select_statements: Vec<String>,
    pub join_statements: Vec<JoinStatement>,
    pub fallback_orderings: Vec<Ordering>,
    pub from_table_override: Option<&'static str>,
    pub predefined_where_conditions: Option<Vec<String>>,
    pub include_full_count: bool,
    pub privileged: bool,
    pub access_filter: AccessFilter,
    pub share_link: Option<ShareLinkJoined>,
    pub enable_tag_cache: bool,
    pub get_secure_query_condition:
        fn(Option<&User>, &QueryParameters, &mut Vec<String>) -> Option<String>,
    /// Table referenced by attribute usages encountered in source query
    pub encountered_tables: HashSet<&'static str>,
}

impl QueryParameters {
    pub fn build_join_statements(&self, skip_optional: bool) -> String {
        self.join_statements
            .iter()
            .filter(|join_statement| {
                !join_statement.optional
                    || !skip_optional
                    || self.encountered_tables.contains(join_statement.table_alias)
            })
            .map(|join_statement| &join_statement.statement)
            .join(" ")
    }
}

#[derive(Clone, Default)]
pub struct QueryBuilderPagination {
    pub limit: Option<String>,
    pub page: Option<u32>,
    pub max_limit: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Ordering {
    pub expression: String,
    pub direction: Direction,
    pub nullable: bool,
    pub table: &'static str,
}

#[derive(Clone)]
pub struct JoinStatement {
    pub statement: String,
    pub table_alias: &'static str,
    pub optional: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Direction {
    Ascending,
    Descending,
}

#[derive(Serialize)]
pub struct SearchResult {
    pub full_count: Option<i64>,
    pub pages: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub posts: Option<Vec<PostQueryObject>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collections: Option<Vec<PostCollectionQueryObject>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collection_items: Option<Vec<PostCollectionItemQueryObject>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_groups: Option<Vec<UserGroupQueryObject>>,
}

fn json_no_store(value: &impl Serialize) -> warp::reply::Response {
    warp::reply::with_header(
        warp::reply::json(value),
        "Cache-Control",
        "private, no-store",
    )
    .into_response()
}

// Preserve serialization failures so TransactionRuntimeError can retry the transaction.
fn map_query_error(error: diesel::result::Error) -> Error {
    match error {
        diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::SerializationFailure,
            _,
        ) => Error::from(error),
        _ => Error::QueryError(error.to_string()),
    }
}

pub async fn search_handler(
    user: Option<User>,
    scope: Option<String>,
    scope_param: Option<String>,
    query_parameters_filter: QueryParametersFilter,
) -> Result<impl Reply, Rejection> {
    query_parameters_filter.validate().map_err(|e| {
        Error::InvalidRequestInputError(format!("Validation failed for QueryParametersFilter: {e}"))
    })?;

    let mut scope = scope
        .map(|scope| {
            Scope::from_str(scope.as_str()).map_err(|_| {
                warp::reject::custom(Error::BadRequestError(format!("Invalid scope '{scope}'")))
            })
        })
        .unwrap_or(Ok(Scope::Post))?;

    if let Some(scope_param) = scope_param {
        if scope == Scope::Collection {
            scope = match scope_param.parse::<i64>() {
                Ok(collection_pk) => Scope::CollectionItem { collection_pk },
                Err(_) => {
                    return Err(warp::reject::custom(Error::BadRequestError(format!(
                        "'{scope_param}' is not a valid i64"
                    ))));
                }
            };
        } else {
            return Err(warp::reject::custom(Error::BadRequestError(format!(
                "Scope {scope:?} does not accept a parameter"
            ))));
        }
    }

    let query_parameters = prepare_query_parameters(&query_parameters_filter, &user, &scope)?;
    let max_limit = query_parameters.pagination.as_ref().map(|p| p.max_limit);

    let collection_link = match (&scope, query_parameters_filter.share_token.as_deref()) {
        (Scope::CollectionItem { collection_pk }, Some(token)) => Some((*collection_pk, token)),
        _ => None,
    };
    if user.is_none()
        && query_parameters.access_filter != AccessFilter::All
        && !(query_parameters.access_filter == AccessFilter::Shared && collection_link.is_some())
    {
        return Err(warp::reject::custom(Error::MissingAuthHeaderError));
    }

    if let Some((collection_pk, token)) = collection_link {
        let mut params = query_parameters;
        let query = query_parameters_filter.query;
        let (ctes, conditions, expensive) =
            compiler::compile_expressions(query.clone(), &mut params, &scope)?;
        let (_search_permit, _expensive_permit) = acquire_search_semaphore(expensive).await?;
        let mut connection = acquire_db_connection().await?;
        let result = run_repeatable_read_transaction(&mut connection, async |connection| {
            let mut params = params;
            params.share_link = share_link::resolve_share_link(token, connection)
                .await?
                .filter(|link| link.is_for_collection(collection_pk));
            if user.is_none()
                && params.access_filter == AccessFilter::Shared
                && params.share_link.is_none()
            {
                return Err(Error::MissingAuthHeaderError.into());
            }
            let sql = compiler::build_sql_string(ctes, conditions, params, &user)?;
            get_search_result::<PostCollectionItemQueryObject>(
                query.unwrap_or_default(),
                sql,
                max_limit,
                expensive,
                connection,
            )
            .await
            .map_err(TransactionRuntimeError::from)
        })
        .await?;
        return Ok(json_no_store(&result));
    }

    let CompiledQuery {
        source_query,
        sql,
        expensive,
    } = compiler::compile_sql(
        query_parameters_filter.query,
        query_parameters,
        &scope,
        &user,
    )?;

    let (_search_permit, _expensive_permit) = acquire_search_semaphore(expensive).await?;

    let mut connection = acquire_db_connection().await?;
    let search_result = match scope {
        Scope::Global => Err(Error::BadRequestError(format!("Invalid scope '{scope:?}'"))),
        Scope::Post | Scope::TagAutoMatchPost => {
            get_search_result::<PostQueryObject>(
                source_query,
                sql,
                max_limit,
                expensive,
                &mut connection,
            )
            .await
        }
        Scope::Collection | Scope::TagAutoMatchCollection => {
            get_search_result::<PostCollectionQueryObject>(
                source_query,
                sql,
                max_limit,
                expensive,
                &mut connection,
            )
            .await
        }
        Scope::CollectionItem { .. } => {
            get_search_result::<PostCollectionItemQueryObject>(
                source_query,
                sql,
                max_limit,
                expensive,
                &mut connection,
            )
            .await
        }
        Scope::UserGroup => {
            get_search_result::<UserGroupQueryObject>(
                source_query,
                sql,
                max_limit,
                expensive,
                &mut connection,
            )
            .await
        }
    }?;

    Ok(warp::reply::json(&search_result).into_response())
}

async fn acquire_search_semaphore<'a>(
    expensive: bool,
) -> Result<(SemaphorePermit<'a>, Option<SemaphorePermit<'a>>), Error> {
    let expensive_permit = if expensive {
        Some(EXPENSIVE_SEARCH_SEMAPHORE.acquire().await.map_err(|e| {
            Error::InternalError(format!("Failed to acquire expensive search permit: {e}"))
        })?)
    } else {
        None
    };

    let search_permit = SEARCH_SEMAPHORE
        .acquire()
        .await
        .map_err(|e| Error::InternalError(format!("Failed to acquire search permit: {e}")))?;

    Ok((search_permit, expensive_permit))
}

#[derive(Serialize)]
pub struct PostDetailed {
    pub pk: i64,
    pub data_url: Option<String>,
    pub source_url: Option<String>,
    pub title: Option<String>,
    pub creation_timestamp: DateTime<Utc>,
    pub edit_timestamp: DateTime<Utc>,
    pub create_user: UserPublic,
    pub edit_user: UserPublic,
    pub score: i32,
    pub s3_object: S3Object,
    pub s3_object_metadata: S3ObjectMetadata,
    pub thumbnail_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s3_object_presigned_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prev_post: Option<PostWindowObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_post: Option<PostWindowObject>,
    #[serde(rename = "is_public")]
    pub public: bool,
    pub public_edit: bool,
    pub description: Option<String>,
    pub is_editable: bool,
    pub can_manage_access: bool,
    pub is_deletable: bool,
    pub tags: Vec<TagUsage>,
    pub group_access: Vec<PostGroupAccessDetailed>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub post_collection_item: Option<PostCollectionItemInformation>,
}

#[derive(Serialize)]
pub struct PostWindowObject {
    pk: i64,
    page: u32,
}

#[derive(Serialize)]
pub struct PostCollectionItemInformation {
    pub post_collection: PostCollectionFull,
    pub added_by: UserPublic,
    pub creation_timestamp: DateTime<Utc>,
    pub pk: i64,
    pub ordinal: i32,
}

pub async fn get_posts_handler(
    user: Option<User>,
    pk_string: String,
    params: ShareLinkParams,
) -> Result<impl Reply, Rejection> {
    let mut pks = pk_string
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|num_str| num_str.parse::<i64>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| {
            Error::BadRequestError(String::from(
                "Post pk string is invalid, must be a comma separated list of i64",
            ))
        })?;

    dedup_vec(&mut pks);
    if pks.is_empty() || pks.len() > 100 {
        return Err(warp::reject::custom(Error::BadRequestError(String::from(
            "Must provide between 1 and 100 pks",
        ))));
    }

    let mut connection = acquire_db_connection().await?;

    let posts = if let Some(token) = params.share_token.as_deref() {
        run_repeatable_read_transaction(&mut connection, async |connection| {
            let shared_pks = match share_link::resolve_share_link(token, connection).await? {
                Some(link) => link.get_granted_post_pks(&pks, connection).await?,
                None => Vec::new(),
            };
            perms::load_posts_secured_with_share_link(&pks, connection, user.as_ref(), &shared_pks)
                .await
                .map_err(TransactionRuntimeError::from)
        })
        .await?
    } else {
        perms::load_posts_secured(&pks, &mut connection, user.as_ref()).await?
    };
    let posts_editable_without_public_edit =
        perms::filter_posts_editable(&mut connection, user.as_ref(), &pks, false).await?;
    let posts_deletable =
        perms::filter_posts_deletable(&mut connection, user.as_ref(), &pks).await?;

    let mut post_tags_map = post::get_posts_tags(&pks, &mut connection)
        .await
        .map_err(Error::from)?;
    let mut post_group_access_map = post::get_posts_group_access(&pks, &mut connection)
        .await
        .map_err(Error::from)?;

    let posts_detailed = posts
        .into_iter()
        .map(|post| PostDetailed {
            pk: post.post.pk,
            data_url: post.post.data_url,
            source_url: post.post.source_url,
            title: post.post.title,
            creation_timestamp: post.post.creation_timestamp,
            edit_timestamp: post.post.edit_timestamp,
            create_user: post.create_user,
            edit_user: post.edit_user,
            score: post.post.score,
            s3_object: post.s3_object,
            s3_object_metadata: post.s3_object_metadata,
            thumbnail_url: post.post.thumbnail_url,
            s3_object_presigned_url: None,
            prev_post: None,
            next_post: None,
            public: post.post.public,
            public_edit: post.post.public_edit,
            description: post.post.description,
            is_editable: posts_editable_without_public_edit.contains(&post.post.pk)
                || (user.is_some() && post.post.public_edit),
            can_manage_access: posts_editable_without_public_edit.contains(&post.post.pk),
            is_deletable: posts_deletable.contains(&post.post.pk),
            tags: post_tags_map.remove(&post.post.pk).unwrap_or_default(),
            group_access: post_group_access_map
                .remove(&post.post.pk)
                .unwrap_or_default(),
            post_collection_item: None,
        })
        .collect::<Vec<_>>();

    Ok(if params.share_token.is_some() {
        json_no_store(&posts_detailed)
    } else {
        warp::reply::json(&posts_detailed).into_response()
    })
}

async fn load_post_with_window(
    connection: &mut AsyncPgConnection,
    user: &Option<User>,
    outer_pk: i64,
    inner_pk: Option<i64>,
    query_parameters_filter: QueryParametersFilter,
    share_link: Option<ShareLinkJoined>,
) -> Result<
    (
        PostJoined,
        Option<PostCollectionItemInformation>,
        Option<PostWindowObject>,
        Option<PostWindowObject>,
    ),
    Error,
> {
    let mut collection_link = None;
    let mut include_window = query_parameters_filter.include_window.unwrap_or(false);
    let (scope, post, post_collection_item) = if let Some(inner_pk) = inner_pk {
        collection_link = share_link.filter(|link| link.is_for_collection(outer_pk));
        let PostCollectionItemJoined {
            post_collection_item,
            added_by,
            post,
            post_collection,
        } = perms::load_post_collection_item_secured(
            outer_pk,
            inner_pk,
            connection,
            user.as_ref(),
            collection_link.as_ref(),
        )
        .await?;
        (
            Scope::CollectionItem {
                collection_pk: outer_pk,
            },
            post,
            Some(PostCollectionItemInformation {
                post_collection: PostCollectionFull {
                    pk: post_collection.post_collection.pk,
                    title: post_collection.post_collection.title,
                    creation_timestamp: post_collection.post_collection.creation_timestamp,
                    create_user: post_collection.create_user.into(),
                    thumbnail_object_key: post_collection
                        .poster_object
                        .as_ref()
                        .and_then(|poster| poster.thumbnail_object_key.clone()),
                    poster_object: post_collection.poster_object.map(|p| p.into()),
                    public: post_collection.post_collection.public,
                    public_edit: post_collection.post_collection.public_edit,
                    description: post_collection.post_collection.description,
                    edit_timestamp: post_collection.post_collection.edit_timestamp,
                },
                added_by,
                creation_timestamp: post_collection_item.creation_timestamp,
                pk: post_collection_item.pk,
                ordinal: post_collection_item.ordinal,
            }),
        )
    } else {
        let post_read_user = match share_link {
            Some(link) => {
                if link.is_for_post(outer_pk) {
                    include_window = false;
                }
                link.get_post_read_user(outer_pk, connection).await?
            }
            None => None,
        };
        let reader = post_read_user.as_ref().or(user.as_ref());
        (
            Scope::Post,
            perms::load_post_secured(outer_pk, connection, reader).await?,
            None,
        )
    };

    let (prev_post, next_post) = if include_window {
        let page = query_parameters_filter.page;
        let mut query_parameters =
            prepare_query_parameters(&query_parameters_filter, user, &scope)?;
        query_parameters.share_link = collection_link;
        let max_limit = query_parameters.pagination.as_ref().map(|p| p.max_limit);
        let sql_query = compiler::compile_window_query(
            post_collection_item
                .as_ref()
                .map(|item| item.pk)
                .unwrap_or(post.post.pk),
            query_parameters_filter.query,
            query_parameters,
            &scope,
            user,
        )?;
        let result = diesel::sql_query(sql_query)
            .get_result::<PostWindowQueryObject>(connection)
            .await
            .optional()
            .map_err(map_query_error)?;

        if let Some(result) = result {
            let limit = result.evaluated_limit;
            if let Some(max_limit) = max_limit
                && limit > max_limit as i32
            {
                return Err(Error::IllegalQueryInputError(format!(
                    "Limit '{limit}' exceeds maximum limit of {MAX_LIMIT}."
                )));
            }

            let page = page.unwrap_or(0);
            let row_number = result.row_number;
            let offset = limit as i64 * page as i64;
            let row_within_page = row_number - offset;

            (
                result.prev.map(|prev| PostWindowObject {
                    pk: prev,
                    page: if row_within_page == 1 {
                        page.saturating_sub(1)
                    } else {
                        page
                    },
                }),
                result.next.map(|next| PostWindowObject {
                    pk: next,
                    page: if row_within_page == limit as i64 {
                        page + 1
                    } else {
                        page
                    },
                }),
            )
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    Ok((post, post_collection_item, prev_post, next_post))
}

pub async fn get_post_handler(
    user: Option<User>,
    outer_pk: i64,
    inner_pk: Option<i64>,
    mut query_parameters_filter: QueryParametersFilter,
) -> Result<impl Reply, Rejection> {
    query_parameters_filter.validate().map_err(|e| {
        Error::InvalidRequestInputError(format!("Validation failed for QueryParametersFilter: {e}"))
    })?;

    let mut connection = acquire_db_connection().await?;

    let share_token = query_parameters_filter.share_token.take();

    let (post, post_collection_item, prev_post, next_post) =
        if let Some(token) = share_token.as_deref() {
            run_repeatable_read_transaction(&mut connection, async |connection| {
                let share_link = share_link::resolve_share_link(token, connection).await?;
                load_post_with_window(
                    connection,
                    &user,
                    outer_pk,
                    inner_pk,
                    query_parameters_filter,
                    share_link,
                )
                .await
                .map_err(TransactionRuntimeError::from)
            })
            .await?
        } else {
            load_post_with_window(
                &mut connection,
                &user,
                outer_pk,
                inner_pk,
                query_parameters_filter,
                None,
            )
            .await?
        };

    let PostJoined {
        post,
        create_user,
        s3_object,
        s3_object_metadata,
        broker,
        edit_user,
    } = post;

    let EditPermissions {
        is_editable,
        can_manage_access,
    } = post
        .get_edit_permissions(user.as_ref(), &mut connection)
        .await?;
    let is_deletable = post.is_deletable(user.as_ref(), &mut connection).await?;
    let tags = post::get_post_tags(post.pk, &mut connection)
        .await
        .map_err(Error::from)?;
    let group_access = post::get_post_group_access(post.pk, &mut connection)
        .await
        .map_err(Error::from)?;

    let s3_object_presigned_url =
        if *PRESIGNED_GET_EXPIRATION_SECS > 0 && broker.enable_presigned_get {
            let now = std::time::Instant::now();

            let result = async {
                let bucket = create_bucket(
                    &broker.bucket,
                    &broker.endpoint,
                    &broker.access_key,
                    &broker.secret_key,
                    broker.is_aws_region,
                )?;

                bucket
                    .presign_get(&s3_object.object_key, *PRESIGNED_GET_EXPIRATION_SECS, None)
                    .await
                    .map_err(Error::from)
            }
            .await;

            match result {
                Ok(presigned_url) => {
                    log::debug!(
                        "Generated presigned URL for post {} object {} after {}ms: {presigned_url}",
                        post.pk,
                        s3_object.object_key,
                        now.elapsed().as_millis()
                    );
                    Some(presigned_url)
                }
                Err(e) => {
                    log::error!(
                        "Failed to generate presigned url for object {} of post {}: {e}",
                        s3_object.object_key,
                        post.pk
                    );
                    None
                }
            }
        } else {
            None
        };

    let response = PostDetailed {
        pk: post.pk,
        data_url: post.data_url,
        source_url: post.source_url,
        title: post.title,
        creation_timestamp: post.creation_timestamp,
        edit_timestamp: post.edit_timestamp,
        create_user,
        edit_user,
        score: post.score,
        s3_object,
        s3_object_metadata,
        thumbnail_url: post.thumbnail_url,
        s3_object_presigned_url,
        prev_post,
        next_post,
        public: post.public,
        public_edit: post.public_edit,
        description: post.description,
        is_editable,
        can_manage_access,
        is_deletable,
        tags,
        group_access,
        post_collection_item,
    };
    Ok(if share_token.is_some() {
        json_no_store(&response)
    } else {
        warp::reply::json(&response).into_response()
    })
}

#[derive(Serialize)]
pub struct PostCollectionDetailed {
    pub pk: i64,
    pub title: String,
    pub create_user: UserPublic,
    pub edit_user: UserPublic,
    pub creation_timestamp: DateTime<Utc>,
    pub edit_timestamp: DateTime<Utc>,
    #[serde(rename = "is_public")]
    pub public: bool,
    pub public_edit: bool,
    pub poster_object: Option<S3Object>,
    pub poster_object_key: Option<String>,
    pub description: Option<String>,
    pub is_editable: bool,
    pub can_manage_access: bool,
    pub is_deletable: bool,
    pub tags: Vec<TagUsage>,
    pub group_access: Vec<PostCollectionGroupAccessDetailed>,
}

pub async fn get_post_collection_handler(
    user: Option<User>,
    post_collection_pk: i64,
    params: ShareLinkParams,
) -> Result<impl Reply, Rejection> {
    let mut connection = acquire_db_connection().await?;

    let PostCollectionJoined {
        post_collection,
        create_user,
        poster_object,
        edit_user,
    } = if let Some(token) = params.share_token.as_deref() {
        run_repeatable_read_transaction(&mut connection, async |connection| {
            let collection_read_user = share_link::resolve_share_link(token, connection)
                .await?
                .filter(|link| link.is_for_collection(post_collection_pk))
                .map(|link| link.create_user);
            perms::load_post_collection_secured(
                post_collection_pk,
                connection,
                collection_read_user.as_ref().or(user.as_ref()),
            )
            .await
            .map_err(TransactionRuntimeError::from)
        })
        .await?
    } else {
        perms::load_post_collection_secured(post_collection_pk, &mut connection, user.as_ref())
            .await?
    };

    let EditPermissions {
        is_editable,
        can_manage_access,
    } = post_collection
        .get_edit_permissions(user.as_ref(), &mut connection)
        .await?;
    let is_deletable = post_collection
        .is_deletable(user.as_ref(), &mut connection)
        .await?;
    let tags = post::get_post_collection_tags(post_collection_pk, &mut connection)
        .await
        .map_err(Error::from)?;
    let group_access = post::get_post_collection_group_access(post_collection_pk, &mut connection)
        .await
        .map_err(Error::from)?;

    let response = PostCollectionDetailed {
        pk: post_collection.pk,
        title: post_collection.title,
        create_user,
        edit_user,
        creation_timestamp: post_collection.creation_timestamp,
        edit_timestamp: post_collection.edit_timestamp,
        public: post_collection.public,
        public_edit: post_collection.public_edit,
        poster_object,
        poster_object_key: post_collection.poster_object_key,
        description: post_collection.description,
        is_editable,
        can_manage_access,
        is_deletable,
        tags,
        group_access,
    };
    Ok(if params.share_token.is_some() {
        json_no_store(&response)
    } else {
        warp::reply::json(&response).into_response()
    })
}

/// Find all posts for the given query string, limited to 9999 results maximum
pub async fn find_all_posts(
    query: String,
    constriction: Option<String>,
    access_filter: Option<AccessFilter>,
    user: &Option<User>,
) -> Result<Vec<PostQueryObject>, Error> {
    let scope = Scope::Post;

    let query_parameters_filter = QueryParametersFilter {
        query: Some(query),
        constriction,
        access_filter,
        ..Default::default()
    };

    let mut query_parameters = prepare_query_parameters(&query_parameters_filter, user, &scope)?;

    query_parameters.pagination = Some(QueryBuilderPagination {
        limit: Some(MAX_FULL_LIMIT.to_string()),
        page: None,
        max_limit: MAX_FULL_LIMIT,
    });

    let CompiledQuery {
        source_query,
        sql,
        expensive,
    } = compiler::compile_sql(
        query_parameters_filter.query,
        query_parameters,
        &scope,
        user,
    )?;

    let (_search_permit, _expensive_permit) = acquire_search_semaphore(expensive).await?;

    let mut connection = acquire_db_connection().await?;
    let search_result = get_search_result::<PostQueryObject>(
        source_query,
        sql,
        Some(MAX_FULL_LIMIT),
        expensive,
        &mut connection,
    )
    .await?;

    const MAX_FIND_ALL_RESULTS: u32 = MAX_FULL_LIMIT - 1;

    if search_result
        .full_count
        .map(|count| count >= MAX_FULL_LIMIT.into())
        .unwrap_or(true)
    {
        Err(Error::TooManyResultsError(
            search_result.full_count.unwrap_or(MAX_FULL_LIMIT.into()) as u32,
            MAX_FIND_ALL_RESULTS,
        ))
    } else {
        Ok(search_result.posts.unwrap_or_default())
    }
}

pub trait SearchQueryResultObject {
    fn get_search_result(objects: Vec<Self>, max_limit: Option<u32>) -> Result<SearchResult, Error>
    where
        Self: Sized,
    {
        let full_count = if objects.is_empty() {
            Some(0)
        } else {
            objects[0].get_full_count()
        };

        let pages: Option<i64> = if objects.is_empty() {
            Some(0)
        } else {
            let limit = objects[0].get_evaluated_limit();
            if let Some(max_limit) = max_limit
                && limit > max_limit as i32
            {
                return Err(Error::IllegalQueryInputError(format!(
                    "Limit '{limit}' exceeds maximum limit of {max_limit}."
                )));
            }
            full_count.map(|full_count| ((full_count as f64) / (limit as f64)).ceil() as i64)
        };

        Ok(Self::construct_search_result(full_count, pages, objects))
    }

    fn construct_search_result(
        full_count: Option<i64>,
        pages: Option<i64>,
        objects: Vec<Self>,
    ) -> SearchResult
    where
        Self: Sized;

    fn get_full_count(&self) -> Option<i64>;

    fn get_evaluated_limit(&self) -> i32;
}

async fn get_search_result<
    T: SearchQueryResultObject + Send + QueryableByName<diesel::pg::Pg> + 'static,
>(
    source_query: String,
    sql_query: String,
    max_limit: Option<u32>,
    expensive: bool,
    connection: &mut AsyncPgConnection,
) -> Result<SearchResult, Error> {
    let instant = std::time::Instant::now();
    let objects = diesel::sql_query(sql_query)
        .load::<T>(connection)
        .await
        .map_err(map_query_error)?;
    let elapsed = instant.elapsed().as_millis();
    if elapsed > 5000 {
        log::warn!(
            "Query [{source_query}] took {elapsed}ms to execute (estimate: {})",
            if expensive { "expensive" } else { "cheap" }
        );
    } else {
        log::debug!(
            "Query [{source_query}] took {elapsed}ms to execute (estimate: {})",
            if expensive { "expensive" } else { "cheap" }
        );
    }

    T::get_search_result(objects, max_limit)
}

pub fn get_global_variables() -> HashMap<String, String> {
    let mut variables = HashMap::new();
    variables.insert(
        String::from("current_utc_timestamp"),
        Utc::now().to_string(),
    );
    variables.insert(
        String::from("current_utc_date"),
        Utc::now().date_naive().to_string(),
    );
    variables
}

pub fn prepare_query_parameters(
    query_parameters_filter: &QueryParametersFilter,
    user: &Option<User>,
    scope: &Scope,
) -> Result<QueryParameters, Error> {
    let mut variables = get_global_variables();
    let access_filter = query_parameters_filter.access_filter.unwrap_or_default();

    if let Some(user) = user {
        variables.insert(String::from("current_user_key"), user.pk.to_string());
    }

    match scope {
        Scope::Global => Err(Error::BadRequestError(format!("Invalid scope '{scope:?}'"))),
        Scope::Post | Scope::TagAutoMatchPost => Ok(QueryParameters {
            pagination: if scope == &Scope::TagAutoMatchPost {
                None
            } else {
                Some(QueryBuilderPagination {
                    limit: query_parameters_filter.limit.map(|l| l.to_string()),
                    page: query_parameters_filter.page,
                    max_limit: MAX_LIMIT,
                })
            },
            ordering: Vec::new(),
            constriction: query_parameters_filter.constriction.clone(),
            variables,
            shuffle: query_parameters_filter.shuffle.unwrap_or(false),
            writable_only: query_parameters_filter.writable_only.unwrap_or(false),
            base_table_name: "post",
            select_statements: if scope == &Scope::TagAutoMatchPost {
                vec![String::from("post.pk AS post_pk")]
            } else {
                vec![
                    String::from("post.pk AS post_pk"),
                    String::from("post.data_url AS post_data_url"),
                    String::from("post.source_url AS post_source_url"),
                    String::from("post.title AS post_title"),
                    String::from("post.creation_timestamp AS post_creation_timestamp"),
                    String::from("post.score AS post_score"),
                    String::from("post.thumbnail_url AS post_thumbnail_url"),
                    String::from("post.public AS post_public"),
                    String::from("post.public_edit AS post_public_edit"),
                    String::from("post.description AS post_description"),
                    String::from("post.edit_timestamp AS post_edit_timestamp"),
                    String::from(
                        "post_s3_object.thumbnail_object_key AS post_thumbnail_object_key",
                    ),
                    String::from("create_user.pk AS post_create_user_pk"),
                    String::from("create_user.user_name AS post_create_user_user_name"),
                    String::from(
                        "create_user.creation_timestamp AS post_create_user_creation_timestamp",
                    ),
                    String::from("create_user.display_name AS post_create_user_display_name"),
                    String::from("create_user.is_admin AS post_create_user_is_admin"),
                    String::from("create_user.is_banned AS post_create_user_is_banned"),
                    String::from(
                        "create_user.avatar_object_key AS post_create_user_avatar_object_key",
                    ),
                    String::from("post_s3_object.object_key AS post_s3_object_object_key"),
                    String::from("post_s3_object.sha256_hash AS post_s3_object_sha256_hash"),
                    String::from("post_s3_object.size_bytes AS post_s3_object_size_bytes"),
                    String::from("post_s3_object.mime_type AS post_s3_object_mime_type"),
                    String::from("post_s3_object.fk_broker AS post_s3_object_fk_broker"),
                    String::from("post_s3_object.fk_uploader AS post_s3_object_fk_uploader"),
                    String::from(
                        "post_s3_object.thumbnail_object_key AS post_s3_object_thumbnail_object_key",
                    ),
                    String::from(
                        "post_s3_object.creation_timestamp AS post_s3_object_creation_timestamp",
                    ),
                    String::from("post_s3_object.filename AS post_s3_object_filename"),
                    String::from(
                        "post_s3_object.hls_master_playlist AS post_s3_object_hls_master_playlist",
                    ),
                    String::from("post_s3_object.hls_disabled AS post_s3_object_hls_disabled"),
                    String::from("post_s3_object.hls_locked_at AS post_s3_object_hls_locked_at"),
                    String::from(
                        "post_s3_object.thumbnail_locked_at AS post_s3_object_thumbnail_locked_at",
                    ),
                    String::from("post_s3_object.hls_fail_count AS post_s3_object_hls_fail_count"),
                    String::from(
                        "post_s3_object.thumbnail_fail_count AS post_s3_object_thumbnail_fail_count",
                    ),
                    String::from(
                        "post_s3_object.thumbnail_disabled AS post_s3_object_thumbnail_disabled",
                    ),
                    String::from(
                        "post_s3_object.preview_object_key AS post_s3_object_preview_object_key",
                    ),
                    String::from("post_s3_object.object_type AS post_s3_object_object_type"),
                    String::from(
                        "s3_object_metadata.object_key AS post_s3_object_metadata_object_key",
                    ),
                    String::from(
                        "s3_object_metadata.file_type AS post_s3_object_metadata_file_type",
                    ),
                    String::from(
                        "s3_object_metadata.file_type_extension AS post_s3_object_metadata_file_type_extension",
                    ),
                    String::from(
                        "s3_object_metadata.mime_type AS post_s3_object_metadata_mime_type",
                    ),
                    String::from("s3_object_metadata.title AS post_s3_object_metadata_title"),
                    String::from("s3_object_metadata.artist AS post_s3_object_metadata_artist"),
                    String::from("s3_object_metadata.album AS post_s3_object_metadata_album"),
                    String::from(
                        "s3_object_metadata.album_artist AS post_s3_object_metadata_album_artist",
                    ),
                    String::from("s3_object_metadata.composer AS post_s3_object_metadata_composer"),
                    String::from("s3_object_metadata.genre AS post_s3_object_metadata_genre"),
                    String::from("s3_object_metadata.date AS post_s3_object_metadata_date"),
                    String::from(
                        "s3_object_metadata.track_number AS post_s3_object_metadata_track_number",
                    ),
                    String::from(
                        "s3_object_metadata.track_count AS post_s3_object_metadata_track_count",
                    ),
                    String::from(
                        "s3_object_metadata.disc_number AS post_s3_object_metadata_disc_number",
                    ),
                    String::from(
                        "s3_object_metadata.disc_count AS post_s3_object_metadata_disc_count",
                    ),
                    String::from(
                        "s3_object_metadata.duration::varchar AS post_s3_object_metadata_duration",
                    ),
                    String::from("s3_object_metadata.width AS post_s3_object_metadata_width"),
                    String::from("s3_object_metadata.height AS post_s3_object_metadata_height"),
                    String::from("s3_object_metadata.size AS post_s3_object_metadata_size"),
                    String::from("s3_object_metadata.bit_rate AS post_s3_object_metadata_bit_rate"),
                    String::from(
                        "s3_object_metadata.format_name AS post_s3_object_metadata_format_name",
                    ),
                    String::from(
                        "s3_object_metadata.format_long_name AS post_s3_object_metadata_format_long_name",
                    ),
                    String::from(
                        "s3_object_metadata.video_stream_count AS post_s3_object_metadata_video_stream_count",
                    ),
                    String::from(
                        "s3_object_metadata.video_codec_name AS post_s3_object_metadata_video_codec_name",
                    ),
                    String::from(
                        "s3_object_metadata.video_codec_long_name AS post_s3_object_metadata_video_codec_long_name",
                    ),
                    String::from(
                        "s3_object_metadata.video_frame_rate AS post_s3_object_metadata_video_frame_rate",
                    ),
                    String::from(
                        "s3_object_metadata.video_bit_rate_max AS post_s3_object_metadata_video_bit_rate_max",
                    ),
                    String::from(
                        "s3_object_metadata.audio_stream_count AS post_s3_object_metadata_audio_stream_count",
                    ),
                    String::from(
                        "s3_object_metadata.audio_codec_name AS post_s3_object_metadata_audio_codec_name",
                    ),
                    String::from(
                        "s3_object_metadata.audio_codec_long_name AS post_s3_object_metadata_audio_codec_long_name",
                    ),
                    String::from(
                        "s3_object_metadata.audio_sample_rate AS post_s3_object_metadata_audio_sample_rate",
                    ),
                    String::from(
                        "s3_object_metadata.audio_channels AS post_s3_object_metadata_audio_channels",
                    ),
                    String::from(
                        "s3_object_metadata.audio_bit_rate_max AS post_s3_object_metadata_audio_bit_rate_max",
                    ),
                    String::from("s3_object_metadata.raw AS post_s3_object_metadata_raw"),
                    String::from("s3_object_metadata.loaded AS post_s3_object_metadata_loaded"),
                ]
            },
            join_statements: vec![
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN s3_object AS post_s3_object ON post_s3_object.object_key = post.s3_object",
                    ),
                    table_alias: "post_s3_object",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN s3_object_metadata ON s3_object_metadata.object_key = post.s3_object",
                    ),
                    table_alias: "s3_object_metadata",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN registered_user create_user ON create_user.pk = post.fk_create_user",
                    ),
                    table_alias: "create_user",
                    optional: true,
                },
            ],
            fallback_orderings: vec![
                Ordering {
                    expression: String::from("post.pk"),
                    direction: Direction::Descending,
                    nullable: false,
                    table: "post",
                },
                Ordering {
                    expression: String::from("s3_object_metadata.object_key"),
                    direction: Direction::Ascending,
                    nullable: false,
                    table: "s3_object_metadata",
                },
            ],
            from_table_override: None,
            predefined_where_conditions: None,
            include_full_count: scope != &Scope::TagAutoMatchPost,
            privileged: scope == &Scope::TagAutoMatchPost,
            access_filter,
            share_link: None,
            enable_tag_cache: scope != &Scope::TagAutoMatchPost && *ENABLE_TAG_CACHE,
            get_secure_query_condition: perms::get_secure_query_condition_string_post,
            encountered_tables: HashSet::new(),
        }),
        Scope::Collection | Scope::TagAutoMatchCollection => Ok(QueryParameters {
            pagination: if scope == &Scope::TagAutoMatchCollection {
                None
            } else {
                Some(QueryBuilderPagination {
                    limit: query_parameters_filter.limit.map(|l| l.to_string()),
                    page: query_parameters_filter.page,
                    max_limit: MAX_LIMIT,
                })
            },
            ordering: Vec::new(),
            constriction: query_parameters_filter.constriction.clone(),
            variables,
            shuffle: query_parameters_filter.shuffle.unwrap_or(false),
            writable_only: query_parameters_filter.writable_only.unwrap_or(false),
            base_table_name: "post_collection",
            select_statements: if scope == &Scope::TagAutoMatchCollection {
                vec![String::from("post_collection.pk AS post_collection_pk")]
            } else {
                vec![
                    String::from("post_collection.pk AS post_collection_pk"),
                    String::from("post_collection.title AS post_collection_title"),
                    String::from(
                        "post_collection.creation_timestamp AS post_collection_creation_timestamp",
                    ),
                    String::from("post_collection.public AS post_collection_public"),
                    String::from("post_collection.public_edit AS post_collection_public_edit"),
                    String::from("post_collection.description AS post_collection_description"),
                    String::from(
                        "post_collection.edit_timestamp AS post_collection_edit_timestamp",
                    ),
                    String::from(
                        "poster_object.thumbnail_object_key AS post_collection_thumbnail_object_key",
                    ),
                    String::from("poster_object.object_key AS post_collection_poster_object_key"),
                    String::from("poster_object.sha256_hash AS post_collection_poster_sha256_hash"),
                    String::from("poster_object.size_bytes AS post_collection_poster_size_bytes"),
                    String::from("poster_object.mime_type AS post_collection_poster_mime_type"),
                    String::from("poster_object.fk_broker AS post_collection_poster_fk_broker"),
                    String::from("poster_object.fk_uploader AS post_collection_poster_fk_uploader"),
                    String::from(
                        "poster_object.thumbnail_object_key AS post_collection_poster_thumbnail_object_key",
                    ),
                    String::from(
                        "poster_object.creation_timestamp AS post_collection_poster_creation_timestamp",
                    ),
                    String::from("poster_object.filename AS post_collection_poster_filename"),
                    String::from(
                        "poster_object.hls_master_playlist AS post_collection_poster_hls_master_playlist",
                    ),
                    String::from(
                        "poster_object.hls_disabled AS post_collection_poster_hls_disabled",
                    ),
                    String::from(
                        "poster_object.hls_locked_at AS post_collection_poster_hls_locked_at",
                    ),
                    String::from(
                        "poster_object.thumbnail_locked_at AS post_collection_poster_thumbnail_locked_at",
                    ),
                    String::from(
                        "poster_object.hls_fail_count AS post_collection_poster_hls_fail_count",
                    ),
                    String::from(
                        "poster_object.thumbnail_fail_count AS post_collection_poster_thumbnail_fail_count",
                    ),
                    String::from(
                        "poster_object.thumbnail_disabled AS post_collection_poster_thumbnail_disabled",
                    ),
                    String::from(
                        "poster_object.preview_object_key AS post_collection_poster_preview_object_key",
                    ),
                    String::from("poster_object.object_type AS post_collection_poster_object_type"),
                    String::from("create_user.pk AS post_collection_create_user_pk"),
                    String::from("create_user.user_name AS post_collection_create_user_user_name"),
                    String::from(
                        "create_user.creation_timestamp AS post_collection_create_user_creation_timestamp",
                    ),
                    String::from(
                        "create_user.display_name AS post_collection_create_user_display_name",
                    ),
                    String::from("create_user.is_admin AS post_collection_create_user_is_admin"),
                    String::from("create_user.is_banned AS post_collection_create_user_is_banned"),
                    String::from(
                        "create_user.avatar_object_key AS post_collection_create_user_avatar_object_key",
                    ),
                ]
            },
            join_statements: vec![
                JoinStatement {
                    statement: String::from(
                        "LEFT JOIN s3_object AS poster_object ON poster_object.object_key = post_collection.poster_object_key",
                    ),
                    table_alias: "poster_object",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN registered_user create_user ON create_user.pk = post_collection.fk_create_user",
                    ),
                    table_alias: "create_user",
                    optional: true,
                },
            ],
            fallback_orderings: vec![Ordering {
                expression: String::from("post_collection.pk"),
                direction: Direction::Descending,
                nullable: false,
                table: "post_collection",
            }],
            from_table_override: None,
            predefined_where_conditions: None,
            include_full_count: scope != &Scope::TagAutoMatchCollection,
            privileged: scope == &Scope::TagAutoMatchCollection,
            access_filter,
            share_link: None,
            enable_tag_cache: scope != &Scope::TagAutoMatchCollection && *ENABLE_TAG_CACHE,
            get_secure_query_condition: perms::get_secure_query_condition_string_collection,
            encountered_tables: HashSet::new(),
        }),
        Scope::CollectionItem { collection_pk } => Ok(QueryParameters {
            pagination: Some(QueryBuilderPagination {
                limit: query_parameters_filter.limit.map(|l| l.to_string()),
                page: query_parameters_filter.page,
                max_limit: MAX_LIMIT,
            }),
            ordering: Vec::new(),
            constriction: query_parameters_filter.constriction.clone(),
            variables,
            shuffle: query_parameters_filter.shuffle.unwrap_or(false),
            writable_only: query_parameters_filter.writable_only.unwrap_or(false),
            base_table_name: "post",
            select_statements: vec![
                String::from("post_collection_item.pk AS post_collection_item_pk"),
                String::from("post_collection_item.ordinal AS post_collection_item_ordinal"),
                String::from(
                    "post_collection_item.creation_timestamp AS post_collection_item_creation_timestamp",
                ),
                String::from(
                    "post_collection_item_added_user.pk AS post_collection_item_added_user_pk",
                ),
                String::from(
                    "post_collection_item_added_user.user_name AS post_collection_item_added_user_user_name",
                ),
                String::from(
                    "post_collection_item_added_user.creation_timestamp AS post_collection_item_added_user_creation_timestamp",
                ),
                String::from(
                    "post_collection_item_added_user.display_name AS post_collection_item_added_user_display_name",
                ),
                String::from(
                    "post_collection_item_added_user.is_admin AS post_collection_item_added_user_is_admin",
                ),
                String::from(
                    "post_collection_item_added_user.is_banned AS post_collection_item_added_user_is_banned",
                ),
                String::from(
                    "post_collection_item_added_user.avatar_object_key AS post_collection_item_added_user_avatar_object_key",
                ),
                // post data
                String::from("post.pk AS post_pk"),
                String::from("post.data_url AS post_data_url"),
                String::from("post.source_url AS post_source_url"),
                String::from("post.title AS post_title"),
                String::from("post.creation_timestamp AS post_creation_timestamp"),
                String::from("post.score AS post_score"),
                String::from("post.thumbnail_url AS post_thumbnail_url"),
                String::from("post.public AS post_public"),
                String::from("post.public_edit AS post_public_edit"),
                String::from("post.description AS post_description"),
                String::from("post.edit_timestamp AS post_edit_timestamp"),
                String::from("post_s3_object.thumbnail_object_key AS post_thumbnail_object_key"),
                String::from("post_create_user.pk AS post_create_user_pk"),
                String::from("post_create_user.user_name AS post_create_user_user_name"),
                String::from(
                    "post_create_user.creation_timestamp AS post_create_user_creation_timestamp",
                ),
                String::from("post_create_user.display_name AS post_create_user_display_name"),
                String::from("post_create_user.is_admin AS post_create_user_is_admin"),
                String::from("post_create_user.is_banned AS post_create_user_is_banned"),
                String::from(
                    "post_create_user.avatar_object_key AS post_create_user_avatar_object_key",
                ),
                String::from("post_s3_object.object_key AS post_s3_object_object_key"),
                String::from("post_s3_object.sha256_hash AS post_s3_object_sha256_hash"),
                String::from("post_s3_object.size_bytes AS post_s3_object_size_bytes"),
                String::from("post_s3_object.mime_type AS post_s3_object_mime_type"),
                String::from("post_s3_object.fk_broker AS post_s3_object_fk_broker"),
                String::from("post_s3_object.fk_uploader AS post_s3_object_fk_uploader"),
                String::from(
                    "post_s3_object.thumbnail_object_key AS post_s3_object_thumbnail_object_key",
                ),
                String::from(
                    "post_s3_object.creation_timestamp AS post_s3_object_creation_timestamp",
                ),
                String::from("post_s3_object.filename AS post_s3_object_filename"),
                String::from(
                    "post_s3_object.hls_master_playlist AS post_s3_object_hls_master_playlist",
                ),
                String::from("post_s3_object.hls_disabled AS post_s3_object_hls_disabled"),
                String::from("post_s3_object.hls_locked_at AS post_s3_object_hls_locked_at"),
                String::from(
                    "post_s3_object.thumbnail_locked_at AS post_s3_object_thumbnail_locked_at",
                ),
                String::from("post_s3_object.hls_fail_count AS post_s3_object_hls_fail_count"),
                String::from(
                    "post_s3_object.thumbnail_fail_count AS post_s3_object_thumbnail_fail_count",
                ),
                String::from(
                    "post_s3_object.thumbnail_disabled AS post_s3_object_thumbnail_disabled",
                ),
                String::from(
                    "post_s3_object.preview_object_key AS post_s3_object_preview_object_key",
                ),
                String::from("post_s3_object.object_type AS post_s3_object_object_type"),
                String::from("s3_object_metadata.object_key AS post_s3_object_metadata_object_key"),
                String::from("s3_object_metadata.file_type AS post_s3_object_metadata_file_type"),
                String::from(
                    "s3_object_metadata.file_type_extension AS post_s3_object_metadata_file_type_extension",
                ),
                String::from("s3_object_metadata.mime_type AS post_s3_object_metadata_mime_type"),
                String::from("s3_object_metadata.title AS post_s3_object_metadata_title"),
                String::from("s3_object_metadata.artist AS post_s3_object_metadata_artist"),
                String::from("s3_object_metadata.album AS post_s3_object_metadata_album"),
                String::from(
                    "s3_object_metadata.album_artist AS post_s3_object_metadata_album_artist",
                ),
                String::from("s3_object_metadata.composer AS post_s3_object_metadata_composer"),
                String::from("s3_object_metadata.genre AS post_s3_object_metadata_genre"),
                String::from("s3_object_metadata.date AS post_s3_object_metadata_date"),
                String::from(
                    "s3_object_metadata.track_number AS post_s3_object_metadata_track_number",
                ),
                String::from(
                    "s3_object_metadata.track_count AS post_s3_object_metadata_track_count",
                ),
                String::from(
                    "s3_object_metadata.disc_number AS post_s3_object_metadata_disc_number",
                ),
                String::from("s3_object_metadata.disc_count AS post_s3_object_metadata_disc_count"),
                String::from(
                    "s3_object_metadata.duration::varchar AS post_s3_object_metadata_duration",
                ),
                String::from("s3_object_metadata.width AS post_s3_object_metadata_width"),
                String::from("s3_object_metadata.height AS post_s3_object_metadata_height"),
                String::from("s3_object_metadata.size AS post_s3_object_metadata_size"),
                String::from("s3_object_metadata.bit_rate AS post_s3_object_metadata_bit_rate"),
                String::from(
                    "s3_object_metadata.format_name AS post_s3_object_metadata_format_name",
                ),
                String::from(
                    "s3_object_metadata.format_long_name AS post_s3_object_metadata_format_long_name",
                ),
                String::from(
                    "s3_object_metadata.video_stream_count AS post_s3_object_metadata_video_stream_count",
                ),
                String::from(
                    "s3_object_metadata.video_codec_name AS post_s3_object_metadata_video_codec_name",
                ),
                String::from(
                    "s3_object_metadata.video_codec_long_name AS post_s3_object_metadata_video_codec_long_name",
                ),
                String::from(
                    "s3_object_metadata.video_frame_rate AS post_s3_object_metadata_video_frame_rate",
                ),
                String::from(
                    "s3_object_metadata.video_bit_rate_max AS post_s3_object_metadata_video_bit_rate_max",
                ),
                String::from(
                    "s3_object_metadata.audio_stream_count AS post_s3_object_metadata_audio_stream_count",
                ),
                String::from(
                    "s3_object_metadata.audio_codec_name AS post_s3_object_metadata_audio_codec_name",
                ),
                String::from(
                    "s3_object_metadata.audio_codec_long_name AS post_s3_object_metadata_audio_codec_long_name",
                ),
                String::from(
                    "s3_object_metadata.audio_sample_rate AS post_s3_object_metadata_audio_sample_rate",
                ),
                String::from(
                    "s3_object_metadata.audio_channels AS post_s3_object_metadata_audio_channels",
                ),
                String::from(
                    "s3_object_metadata.audio_bit_rate_max AS post_s3_object_metadata_audio_bit_rate_max",
                ),
                String::from("s3_object_metadata.raw AS post_s3_object_metadata_raw"),
                String::from("s3_object_metadata.loaded AS post_s3_object_metadata_loaded"),
                // collection data
                String::from("post_collection.pk AS post_collection_pk"),
                String::from("post_collection.title AS post_collection_title"),
                String::from(
                    "post_collection.creation_timestamp AS post_collection_creation_timestamp",
                ),
                String::from("post_collection.public AS post_collection_public"),
                String::from("post_collection.public_edit AS post_collection_public_edit"),
                String::from("post_collection.description AS post_collection_description"),
                String::from("post_collection.edit_timestamp AS post_collection_edit_timestamp"),
                String::from(
                    "poster_object.thumbnail_object_key AS post_collection_thumbnail_object_key",
                ),
                String::from("poster_object.object_key AS post_collection_poster_object_key"),
                String::from("poster_object.sha256_hash AS post_collection_poster_sha256_hash"),
                String::from("poster_object.size_bytes AS post_collection_poster_size_bytes"),
                String::from("poster_object.mime_type AS post_collection_poster_mime_type"),
                String::from("poster_object.fk_broker AS post_collection_poster_fk_broker"),
                String::from("poster_object.fk_uploader AS post_collection_poster_fk_uploader"),
                String::from(
                    "poster_object.thumbnail_object_key AS post_collection_poster_thumbnail_object_key",
                ),
                String::from(
                    "poster_object.creation_timestamp AS post_collection_poster_creation_timestamp",
                ),
                String::from("poster_object.filename AS post_collection_poster_filename"),
                String::from(
                    "poster_object.hls_master_playlist AS post_collection_poster_hls_master_playlist",
                ),
                String::from("poster_object.hls_disabled AS post_collection_poster_hls_disabled"),
                String::from("poster_object.hls_locked_at AS post_collection_poster_hls_locked_at"),
                String::from(
                    "poster_object.thumbnail_locked_at AS post_collection_poster_thumbnail_locked_at",
                ),
                String::from(
                    "poster_object.hls_fail_count AS post_collection_poster_hls_fail_count",
                ),
                String::from(
                    "poster_object.thumbnail_fail_count AS post_collection_poster_thumbnail_fail_count",
                ),
                String::from(
                    "poster_object.thumbnail_disabled AS post_collection_poster_thumbnail_disabled",
                ),
                String::from(
                    "poster_object.preview_object_key AS post_collection_poster_preview_object_key",
                ),
                String::from("poster_object.object_type AS post_collection_poster_object_type"),
                String::from("post_collection_create_user.pk AS post_collection_create_user_pk"),
                String::from(
                    "post_collection_create_user.user_name AS post_collection_create_user_user_name",
                ),
                String::from(
                    "post_collection_create_user.creation_timestamp AS post_collection_create_user_creation_timestamp",
                ),
                String::from(
                    "post_collection_create_user.display_name AS post_collection_create_user_display_name",
                ),
                String::from(
                    "post_collection_create_user.is_admin AS post_collection_create_user_is_admin",
                ),
                String::from(
                    "post_collection_create_user.is_banned AS post_collection_create_user_is_banned",
                ),
                String::from(
                    "post_collection_create_user.avatar_object_key AS post_collection_create_user_avatar_object_key",
                ),
            ],
            join_statements: vec![
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN post ON post_collection_item.fk_post = post.pk",
                    ),
                    table_alias: "post",
                    optional: false,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN post_collection ON post_collection_item.fk_post_collection = post_collection.pk",
                    ),
                    table_alias: "post_collection",
                    optional: false,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN registered_user post_collection_item_added_user ON post_collection_item.fk_added_by = post_collection_item_added_user.pk",
                    ),
                    table_alias: "post_collection_item_added_user",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN s3_object post_s3_object ON post_s3_object.object_key = post.s3_object",
                    ),
                    table_alias: "post_s3_object",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN s3_object_metadata ON s3_object_metadata.object_key = post.s3_object",
                    ),
                    table_alias: "s3_object_metadata",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN registered_user post_create_user ON post_create_user.pk = post.fk_create_user",
                    ),
                    table_alias: "post_create_user",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "LEFT JOIN s3_object AS poster_object ON poster_object.object_key = post_collection.poster_object_key",
                    ),
                    table_alias: "poster_object",
                    optional: true,
                },
                JoinStatement {
                    statement: String::from(
                        "INNER JOIN registered_user post_collection_create_user ON post_collection_create_user.pk = post_collection.fk_create_user",
                    ),
                    table_alias: "post_collection_create_user",
                    optional: true,
                },
            ],
            fallback_orderings: vec![Ordering {
                expression: String::from("post_collection_item.ordinal"),
                direction: Direction::Ascending,
                nullable: false,
                table: "post_collection_item",
            }],
            from_table_override: Some("post_collection_item"),
            predefined_where_conditions: Some(vec![format!(
                "post_collection_item.fk_post_collection = {collection_pk}"
            )]),
            include_full_count: true,
            privileged: false,
            access_filter,
            share_link: None,
            enable_tag_cache: *ENABLE_TAG_CACHE,
            get_secure_query_condition: perms::get_secure_query_condition_string_collection_item,
            encountered_tables: HashSet::new(),
        }),
        Scope::UserGroup => Ok(QueryParameters {
            pagination: Some(QueryBuilderPagination {
                limit: query_parameters_filter.limit.map(|l| l.to_string()),
                page: query_parameters_filter.page,
                max_limit: MAX_LIMIT,
            }),
            ordering: Vec::new(),
            constriction: query_parameters_filter.constriction.clone(),
            variables,
            shuffle: query_parameters_filter.shuffle.unwrap_or(false),
            writable_only: query_parameters_filter.writable_only.unwrap_or(false),
            base_table_name: "user_group",
            select_statements: vec![
                String::from("user_group.pk AS user_group_pk"),
                String::from("user_group.name AS user_group_name"),
                String::from("user_group.public AS user_group_public"),
                String::from("user_group_owner_user.pk AS user_group_owner_user_pk"),
                String::from("user_group_owner_user.user_name AS user_group_owner_user_user_name"),
                String::from(
                    "user_group_owner_user.creation_timestamp AS user_group_owner_user_creation_timestamp",
                ),
                String::from(
                    "user_group_owner_user.display_name AS user_group_owner_user_display_name",
                ),
                String::from("user_group_owner_user.is_admin AS user_group_owner_user_is_admin"),
                String::from("user_group_owner_user.is_banned AS user_group_owner_user_is_banned"),
                String::from(
                    "user_group_owner_user.avatar_object_key AS user_group_owner_user_avatar_object_key",
                ),
                String::from("user_group.creation_timestamp AS user_group_creation_timestamp"),
                String::from("user_group.description AS user_group_description"),
                String::from("user_group.allow_member_invite AS user_group_allow_member_invite"),
                String::from("user_group.avatar_object_key AS user_group_avatar_object_key"),
                String::from("user_group.edit_timestamp AS user_group_edit_timestamp"),
            ],
            join_statements: vec![JoinStatement {
                statement: String::from(
                    "INNER JOIN registered_user user_group_owner_user ON user_group.fk_owner = user_group_owner_user.pk",
                ),
                table_alias: "user_group_owner_user",
                optional: true,
            }],
            fallback_orderings: vec![Ordering {
                expression: String::from("user_group.pk"),
                direction: Direction::Descending,
                nullable: false,
                table: "user_group",
            }],
            from_table_override: None,
            predefined_where_conditions: None,
            include_full_count: true,
            privileged: false,
            access_filter,
            share_link: None,
            enable_tag_cache: *ENABLE_TAG_CACHE,
            get_secure_query_condition: |user, query_parameters, _| {
                if (query_parameters.privileged
                    || (user.is_some() && user.as_ref().unwrap().is_admin))
                    && query_parameters.access_filter == AccessFilter::All
                {
                    return None;
                }

                if user.is_none() && query_parameters.access_filter != AccessFilter::All {
                    return Some(String::from("FALSE"));
                }

                let user_key = user
                    .as_ref()
                    .map(|u| u.pk.to_string())
                    .unwrap_or_else(|| String::from("NULL"));

                if query_parameters.access_filter == AccessFilter::Own {
                    return Some(format!("user_group.fk_owner = {user_key}"));
                }

                let (group_access_write_cond, public_cond) = if query_parameters.writable_only {
                    ("user_group_membership.administrator", "FALSE")
                } else if query_parameters.access_filter == AccessFilter::Shared {
                    ("TRUE", "FALSE")
                } else {
                    ("TRUE", "user_group.public")
                };

                let membership_cond = if user.is_some() {
                    format!(
                        r#"
                        EXISTS(
                            SELECT * FROM user_group_membership
                            WHERE NOT revoked AND fk_group = user_group.pk AND fk_user = {user_key} AND {group_access_write_cond}
                        )
                        "#
                    )
                } else {
                    String::from("FALSE")
                };

                Some(format!(
                    "({public_cond} OR user_group.fk_owner = {user_key} OR {membership_cond})"
                ))
            },
            encountered_tables: HashSet::new(),
        }),
    }
}

#[derive(Deserialize, Validate)]
pub struct AnalyzeQueryRequest {
    pub cursor_pos: Option<usize>,
    #[validate(length(min = 0, max = 1024))]
    pub query: String,
    pub scope: Option<String>,
}

#[derive(Serialize)]
pub struct AnalyzeQueryResponse {
    pub error: Option<QueryCompilationError>,
    pub suggestions: Vec<QueryAutocompleteSuggestion>,
}

#[derive(Serialize)]
pub struct QueryAutocompleteSuggestion {
    pub text: String,
    pub display: String,
    pub target_location: Location,
    pub suggestion_type: QueryAutocompleteSuggestionType,
}

#[derive(Serialize)]
pub struct QueryAutocompleteSuggestionType {
    pub name: &'static str,
    pub prefix: Option<&'static str>,
}

#[derive(Serialize)]
pub struct QueryCompilationError {
    pub phase: String,
    pub errors: Vec<compiler::Error>,
}

pub async fn analyze_query_handler(request: AnalyzeQueryRequest) -> Result<impl Reply, Rejection> {
    request.validate().map_err(|e| {
        Error::InvalidRequestInputError(format!("Validation failed for AnalyzeQueryRequest: {e}"))
    })?;

    let mut log = Log { errors: Vec::new() };
    let query_len = request.query.len();
    let mut ast = match compiler::compile_ast(request.query, &mut log, false) {
        Ok(ast) => ast,
        Err(Error::QueryCompilationError(phase, errors)) => {
            return Ok(warp::reply::json(&AnalyzeQueryResponse {
                error: Some(QueryCompilationError { phase, errors }),
                suggestions: Vec::new(),
            }));
        }
        Err(e) => return Err(warp::reject::custom(e)),
    };

    let scope = request
        .scope
        .map(|scope| {
            Scope::from_str(scope.as_str()).map_err(|_| {
                warp::reject::custom(Error::BadRequestError(format!("Invalid scope '{scope}'")))
            })
        })
        .unwrap_or(Ok(Scope::Post))?;

    // find the statement and nested expression at the current cursor position
    // the cursor position refers to the index of the char to the right of the cursor
    // so, the cursor position at the start of the string is 0 and equal to the length of the string at the end of the string
    // thus, for an expression to lie at the given cursor position its start location must be lower than cursor position (cursor being located in front of the expression doesn't count)
    // and its end location + 1 greater or equal to the cursor position (cursor located after expression counts for autocomplete)
    //
    // | = cursor
    // "|test" start = 0, end = 3, cursor = 0 -> doesn't count
    // "te|st" start = 0, end = 3, cursor = 2 -> counts
    // "test|" start = 0, end = 3, cursor = 4 -> counts

    let pos = request.cursor_pos.unwrap_or(query_len);
    let current_statement = ast
        .node_type
        .statements
        .iter()
        .find(|statement| statement.location.start < pos && statement.location.end + 1 >= pos);

    let suggestions = if let Some(current_statement) = current_statement {
        if let Some(expression_statement) = current_statement
            .node_type
            .downcast_ref::<ExpressionStatement>()
        {
            let expression = find_nested_expression(pos, &expression_statement.expression_node);

            find_expression_autocomplete_suggestions(expression, &scope).await?
        } else if let Some(modifier_statement) =
            current_statement.node_type.downcast_ref::<ModifierNode>()
        {
            let nested_expression = modifier_statement.unnest().find(|expression| {
                expression.location.start < pos && expression.location.end + 1 >= pos
            });

            if let Some(nested_expression) = nested_expression {
                let expression = find_nested_expression(pos, nested_expression);
                find_expression_autocomplete_suggestions(expression, &scope).await?
            } else {
                find_matching_map_keys(
                    &scope.get_modifiers(),
                    &modifier_statement.identifier,
                    current_statement.location,
                    "%",
                    "modifier",
                    "()",
                )
            }
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    let error = if log.errors.is_empty() {
        let mut semantic_analysis_visitor = SemanticAnalysisVisitor::new();
        ast.accept(&mut semantic_analysis_visitor, &scope, &mut log);
        if !log.errors.is_empty() {
            Some(QueryCompilationError {
                phase: String::from("semantic analysis"),
                errors: log.errors,
            })
        } else {
            None
        }
    } else {
        None
    };

    Ok(warp::reply::json(&AnalyzeQueryResponse {
        error,
        suggestions,
    }))
}

#[inline]
pub fn string_is_valid_ident(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().map(char::is_alphabetic).unwrap_or(false)
        && chars.all(lexer::char_is_valid_identifier)
        && lexer::Tag::from_str(s).is_err()
}

async fn find_expression_autocomplete_suggestions(
    expression: &Node<dyn ExpressionNode>,
    scope: &Scope,
) -> Result<Vec<QueryAutocompleteSuggestion>, Error> {
    if let Some(post_tag_node) = expression.node_type.downcast_ref::<PostTagNode>() {
        let mut connection = acquire_db_connection().await?;
        let found_tags = tag::table
            .filter(tag::tag_name.ilike(format!("{}%", post_tag_node.identifier)))
            .order_by((char_length(tag::tag_name).asc(), tag::tag_name.asc()))
            .limit(10)
            .load::<Tag>(&mut connection)
            .await
            .map_err(Error::from)?;

        let tag_suggestions = found_tags
            .into_iter()
            .map(|tag| QueryAutocompleteSuggestion {
                text: if string_is_valid_ident(&tag.tag_name) {
                    tag.tag_name.clone()
                } else {
                    format!("`{}`", tag.tag_name)
                },
                display: tag.tag_name,
                target_location: expression.location,
                suggestion_type: QueryAutocompleteSuggestionType {
                    name: "tag",
                    prefix: None,
                },
            })
            .collect::<Vec<_>>();

        Ok(tag_suggestions)
    } else if let Some(attribute_node) = expression.node_type.downcast_ref::<AttributeNode>() {
        Ok(find_matching_map_keys(
            &scope.get_attributes(),
            &attribute_node.identifier,
            expression.location,
            "@",
            "attribute",
            "",
        ))
    } else if let Some(function_call_node) = expression.node_type.downcast_ref::<FunctionCallNode>()
    {
        Ok(find_matching_map_keys(
            &scope.get_functions(),
            &function_call_node.identifier,
            expression.location,
            ".",
            "function",
            "()",
        ))
    } else if let Some(variable_node) = expression.node_type.downcast_ref::<VariableNode>() {
        Ok(find_matching_map_keys(
            &scope.get_variables(),
            &variable_node.identifier,
            expression.location,
            ":",
            "variable",
            "",
        ))
    } else {
        Ok(Vec::new())
    }
}

fn find_matching_map_keys<T>(
    map: &HashMap<&'static str, T>,
    entered_identifier: &str,
    target_location: Location,
    suggestion_type_prefix: &'static str,
    suggestion_type_name: &'static str,
    suggestion_type_suffix: &'static str,
) -> Vec<QueryAutocompleteSuggestion> {
    let mut matching_keys = map
        .keys()
        .filter(|key| key.starts_with(&entered_identifier.to_lowercase()))
        .collect::<Vec<_>>();

    matching_keys.sort_unstable_by(|a, b| match a.len().cmp(&b.len()) {
        cmp::Ordering::Equal => a.cmp(b),
        o => o,
    });

    matching_keys
        .into_iter()
        .take(10)
        .map(|key| QueryAutocompleteSuggestion {
            text: format!("{suggestion_type_prefix}{key}{suggestion_type_suffix}"),
            display: String::from(*key),
            target_location,
            suggestion_type: QueryAutocompleteSuggestionType {
                name: suggestion_type_name,
                prefix: Some(suggestion_type_prefix),
            },
        })
        .collect()
}

fn find_nested_expression(
    pos: usize,
    expression: &Node<dyn ExpressionNode>,
) -> &Node<dyn ExpressionNode> {
    let found_nested_expression = expression
        .node_type
        .unnest()
        .find(|expression| expression.location.start < pos && expression.location.end + 1 >= pos);

    if let Some(nested_expression) = found_nested_expression {
        find_nested_expression(pos, nested_expression)
    } else {
        expression
    }
}

pub type ApplyOrderFn<'a, ST, QS, DB> = dyn FnOnce(bool, BoxedSelectStatement<'a, ST, QS, DB>) -> BoxedSelectStatement<'a, ST, QS, DB>
    + Send;

/// Helper function to apply ordering to a query based on a map of ordering keys to a function applying the ordering, see `order_by_col`
/// `ordering`: e.g. "group.name" or "-creation_timestamp"
/// `default_ordering`: fallback when `ordering` is None/empty, tuple for (key, is_descending)
pub fn apply_key_ordering<'a, ST, QS, DB>(
    mut ordering_key: Option<String>,
    default_ordering: (&'static str, bool),
    query: BoxedSelectStatement<'a, ST, QS, DB>,
    mut key_col_map: HashMap<&'static str, Box<ApplyOrderFn<'a, ST, QS, DB>>>,
) -> Result<BoxedSelectStatement<'a, ST, QS, DB>, Error>
where
    DB: diesel::backend::Backend + 'a,
{
    let (key, desc) = if let Some(mut ord) = ordering_key.take().filter(|s| !s.is_empty()) {
        let is_desc = if ord.starts_with('-') {
            ord.remove(0);
            true
        } else {
            false
        };
        (ord, is_desc)
    } else {
        (default_ordering.0.to_string(), default_ordering.1)
    };

    if let Some(apply) = key_col_map.remove(key.as_str()) {
        Ok(apply(desc, query))
    } else {
        Err(Error::InvalidReferencePathError(key))
    }
}

/// Helper function to apply an ordering to a query given the provided column expression
pub fn order_by_col<'a, ST, QS, DB, C>(
    q: BoxedSelectStatement<'a, ST, QS, DB>,
    desc: bool,
    col: C,
) -> BoxedSelectStatement<'a, ST, QS, DB>
where
    DB: diesel::backend::Backend + 'a,
    C: diesel::Expression + QueryId + 'static,
    C::SqlType: SingleValue,
    BoxedSelectStatement<'a, ST, QS, DB>: OrderDsl<C, Output = BoxedSelectStatement<'a, ST, QS, DB>>
        + OrderDsl<diesel::dsl::Desc<C>, Output = BoxedSelectStatement<'a, ST, QS, DB>>,
{
    if desc {
        QueryDsl::order(q, ExpressionMethods::desc(col))
    } else {
        QueryDsl::order(q, col)
    }
}

pub fn order_by_col_fn<'a, ST, QS, DB, C>(col: C) -> Box<ApplyOrderFn<'a, ST, QS, DB>>
where
    DB: diesel::backend::Backend + 'a,
    C: diesel::Expression + QueryId + Send + 'static,
    C::SqlType: SingleValue,
    BoxedSelectStatement<'a, ST, QS, DB>: OrderDsl<C, Output = BoxedSelectStatement<'a, ST, QS, DB>>
        + OrderDsl<diesel::dsl::Desc<C>, Output = BoxedSelectStatement<'a, ST, QS, DB>>,
{
    Box::new(move |desc, q| order_by_col(q, desc, col))
}

/// Same as order_by_col_fn, but additionally applies a tie-breaker via `then_order_by`.
/// `tie` can be any expression accepted by `ThenOrderDsl` (e.g. `table::pk.desc()`).
pub fn order_by_col_with_tie_fn<'a, ST, QS, DB, C, T>(
    col: C,
    tie: T,
) -> Box<ApplyOrderFn<'a, ST, QS, DB>>
where
    DB: diesel::backend::Backend + 'a,
    C: diesel::Expression + QueryId + Send + 'static,
    C::SqlType: SingleValue,
    T: Send + 'static,
    BoxedSelectStatement<'a, ST, QS, DB>: OrderDsl<C, Output = BoxedSelectStatement<'a, ST, QS, DB>>
        + OrderDsl<diesel::dsl::Desc<C>, Output = BoxedSelectStatement<'a, ST, QS, DB>>
        + ThenOrderDsl<T, Output = BoxedSelectStatement<'a, ST, QS, DB>>,
{
    Box::new(move |desc, q| {
        let q = order_by_col(q, desc, col);
        QueryDsl::then_order_by(q, tie)
    })
}

pub mod functions {
    use diesel::sql_types::{Integer, Nullable, Text};
    define_sql_function!(fn lower(x: Text) -> Text);
    define_sql_function!(fn char_length(x: Text) -> Integer);
    define_sql_function!(fn substring(s: Text, start: Integer, len: Integer) -> Text);
    define_sql_function!(fn evaluate_tag_auto_match_condition(compiled_query: Nullable<Text>, filter_condition: Nullable<Text>) -> Bool);
}
