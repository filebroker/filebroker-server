use super::{ApplyOrderFn, apply_key_ordering, order_by_col_with_tie_fn};
use crate::{
    acquire_db_connection,
    error::Error,
    model::{NewShareLink, ShareLink, User, UserPublic},
    perms, retry_on_constraint_violation, run_repeatable_read_transaction,
    run_serializable_transaction,
    schema::{post, post_collection, registered_user, share_link},
    util::deserialize_double_option,
};
use chrono::{DateTime, Utc};
use diesel::{
    BoolExpressionMethods, ExpressionMethods, IntoSql, NullableExpressionMethods,
    OptionalExtension, QueryDsl, dsl::exists, dsl::not, sql_types::Bool,
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use rand::distr::{Alphanumeric, SampleString};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use validator::Validate;
use warp::{Rejection, Reply};

const TOKEN_LENGTH: usize = 32;

#[derive(Deserialize)]
pub struct ShareLinkParams {
    pub share_token: Option<String>,
}

#[derive(Deserialize)]
pub struct CreateShareLinkRequest {
    post_pk: Option<i64>,
    post_collection_pk: Option<i64>,
    expiration_timestamp: Option<DateTime<Utc>>,
}

#[derive(Deserialize, Validate)]
pub struct GetShareLinksParams {
    post_pk: Option<i64>,
    post_collection_pk: Option<i64>,
    #[validate(range(min = 1, max = 50))]
    limit: Option<u32>,
    #[validate(range(min = 0, max = 1000))]
    page: Option<u32>,
    ordering: Option<String>,
    active_only: Option<bool>,
}

#[derive(Serialize)]
struct ShareLinkDetailed {
    #[serde(flatten)]
    link: ShareLink,
    create_user: UserPublic,
    active: bool,
}

#[derive(Serialize)]
struct GetShareLinksResponse {
    total_count: i64,
    share_links: Vec<ShareLinkDetailed>,
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum ShareTarget {
    Post(i64),
    Collection(i64),
}

impl ShareTarget {
    fn from_pks(post_pk: Option<i64>, collection_pk: Option<i64>) -> Result<Self, Error> {
        match (post_pk, collection_pk) {
            (Some(pk), None) => Ok(Self::Post(pk)),
            (None, Some(pk)) => Ok(Self::Collection(pk)),
            _ => Err(Error::InvalidRequestInputError(
                "Provide exactly one of post_pk and post_collection_pk".into(),
            )),
        }
    }
}

fn validate_expiration(expiration: Option<DateTime<Utc>>) -> Result<(), Error> {
    if expiration.is_some_and(|value| value <= Utc::now()) {
        return Err(Error::InvalidRequestInputError(
            "expiration_timestamp must be in the future".into(),
        ));
    }
    Ok(())
}

pub async fn create_share_link_handler(
    request: CreateShareLinkRequest,
    user: User,
) -> Result<impl Reply, Rejection> {
    let target = ShareTarget::from_pks(request.post_pk, request.post_collection_pk)?;
    validate_expiration(request.expiration_timestamp)?;

    let mut connection = acquire_db_connection().await?;
    let link = run_serializable_transaction(&mut connection, async |connection| {
        // A share token never counts as permission to issue another token.
        perms::check_share_target_access(target, &user, connection).await?;
        let token = Alphanumeric.sample_string(&mut rand::rng(), TOKEN_LENGTH);
        diesel::insert_into(share_link::table)
            .values(&NewShareLink {
                token,
                fk_post: request.post_pk,
                fk_post_collection: request.post_collection_pk,
                fk_create_user: user.pk,
                expiration_timestamp: request.expiration_timestamp,
            })
            .get_result::<ShareLink>(connection)
            .await
            .map_err(retry_on_constraint_violation)
    })
    .await?;

    Ok(warp::reply::json(&ShareLinkDetailed {
        link,
        create_user: user.into(),
        active: true,
    }))
}

#[diesel::dsl::auto_type]
fn get_share_link_management_condition(user: &User) -> _ {
    let user_pk: i64 = user.pk;
    let is_admin: bool = user.is_admin;
    is_admin
        .into_sql::<Bool>()
        .or(share_link::fk_create_user.eq(user_pk))
        .or(exists(
            post::table
                .filter(post::pk.nullable().eq(share_link::fk_post))
                .filter(post::fk_create_user.eq(user_pk)),
        ))
        .or(exists(
            post_collection::table
                .filter(
                    post_collection::pk
                        .nullable()
                        .eq(share_link::fk_post_collection),
                )
                .filter(post_collection::fk_create_user.eq(user_pk)),
        ))
}

#[diesel::dsl::auto_type]
fn get_share_link_active_condition(now: DateTime<Utc>) -> _ {
    not(share_link::revoked).and(
        share_link::expiration_timestamp
            .is_null()
            .or(share_link::expiration_timestamp.gt(now)),
    )
}

pub async fn get_share_links_handler(
    params: GetShareLinksParams,
    user: User,
) -> Result<impl Reply, Rejection> {
    params
        .validate()
        .map_err(|e| Error::InvalidRequestInputError(e.to_string()))?;
    let own_only = params.post_pk.is_none() && params.post_collection_pk.is_none();
    if !own_only {
        ShareTarget::from_pks(params.post_pk, params.post_collection_pk)?;
    }

    let mut connection = acquire_db_connection().await?;
    let response = run_repeatable_read_transaction(&mut connection, async |connection| {
        let now = Utc::now();
        let filter = get_share_link_management_condition(&user)
            .and(
                (!own_only)
                    .into_sql::<Bool>()
                    .or(share_link::fk_create_user.eq(user.pk)),
            )
            .and(
                params
                    .post_pk
                    .is_none()
                    .into_sql::<Bool>()
                    .or(share_link::fk_post.eq(params.post_pk)),
            )
            .and(
                params
                    .post_collection_pk
                    .is_none()
                    .into_sql::<Bool>()
                    .or(share_link::fk_post_collection.eq(params.post_collection_pk)),
            )
            .and(
                (!params.active_only.unwrap_or(false))
                    .into_sql::<Bool>()
                    .or(get_share_link_active_condition(now)),
            );

        let total_count = share_link::table
            .filter(filter)
            .count()
            .get_result::<i64>(connection)
            .await?;
        let query = share_link::table
            .inner_join(registered_user::table)
            .filter(filter);
        let mut ordering: HashMap<&'static str, Box<ApplyOrderFn<_, _, _>>> = HashMap::new();
        ordering.insert(
            "creation_timestamp",
            order_by_col_with_tie_fn(share_link::creation_timestamp, share_link::pk.desc()),
        );
        ordering.insert(
            "expiration_timestamp",
            order_by_col_with_tie_fn(share_link::expiration_timestamp, share_link::pk.desc()),
        );
        ordering.insert(
            "create_user",
            order_by_col_with_tie_fn(share_link::fk_create_user, share_link::pk.desc()),
        );
        let limit = params.limit.unwrap_or(50);
        let records = apply_key_ordering(
            params.ordering,
            ("creation_timestamp", true),
            query.into_boxed(),
            ordering,
        )?
        .limit(limit as i64)
        .offset((params.page.unwrap_or(0) * limit) as i64)
        .load::<(ShareLink, UserPublic)>(connection)
        .await?;
        let share_links = records
            .into_iter()
            .map(|(link, create_user)| ShareLinkDetailed {
                active: !link.revoked
                    && link
                        .expiration_timestamp
                        .is_none_or(|expiration| expiration > now),
                link,
                create_user,
            })
            .collect();
        Ok(GetShareLinksResponse {
            total_count,
            share_links,
        })
    })
    .await?;
    Ok(super::json_no_store(&response))
}

pub async fn revoke_share_link_handler(pk: i64, user: User) -> Result<impl Reply, Rejection> {
    let mut connection = acquire_db_connection().await?;
    let link = diesel::update(
        share_link::table
            .find(pk)
            .filter(get_share_link_management_condition(&user)),
    )
    .set(share_link::revoked.eq(true))
    .get_result::<ShareLink>(&mut connection)
    .await
    .optional()
    .map_err(Error::from)?
    .ok_or(Error::InaccessibleObjectError(pk))?;
    Ok(warp::reply::json(&link))
}

#[derive(Deserialize)]
pub struct EditShareLinkRequest {
    #[serde(default, deserialize_with = "deserialize_double_option")]
    expiration_timestamp: Option<Option<DateTime<Utc>>>,
}

pub async fn edit_share_link_handler(
    pk: i64,
    request: EditShareLinkRequest,
    user: User,
) -> Result<impl Reply, Rejection> {
    validate_expiration(request.expiration_timestamp.flatten())?;
    let mut connection = acquire_db_connection().await?;
    let editable_link = share_link::table
        .find(pk)
        .filter(get_share_link_management_condition(&user))
        .filter(get_share_link_active_condition(Utc::now()));

    let link = if let Some(expiration_timestamp) = request.expiration_timestamp {
        diesel::update(editable_link)
            .set(share_link::expiration_timestamp.eq(expiration_timestamp))
            .get_result::<ShareLink>(&mut connection)
            .await
    } else {
        editable_link.get_result::<ShareLink>(&mut connection).await
    }
    .optional()
    .map_err(Error::from)?
    .ok_or(Error::InaccessibleObjectError(pk))?;
    Ok(warp::reply::json(&link))
}

#[derive(Clone)]
pub(crate) struct ShareLinkJoined {
    share_link: ShareLink,
    pub(crate) create_user: User,
}

pub(super) async fn resolve_share_link(
    token: &str,
    connection: &mut AsyncPgConnection,
) -> Result<Option<ShareLinkJoined>, Error> {
    if token.len() != TOKEN_LENGTH || !token.bytes().all(|c| c.is_ascii_alphanumeric()) {
        return Ok(None);
    }
    let Some((share_link, create_user)) = share_link::table
        .inner_join(registered_user::table)
        .filter(share_link::token.eq(token))
        .filter(get_share_link_active_condition(Utc::now()))
        .first::<(ShareLink, User)>(connection)
        .await
        .optional()?
    else {
        return Ok(None);
    };

    let target = ShareTarget::from_pks(share_link.fk_post, share_link.fk_post_collection)?;
    match perms::check_share_target_access(target, &create_user, connection).await {
        Ok(()) => Ok(Some(ShareLinkJoined {
            share_link,
            create_user,
        })),
        Err(Error::InaccessibleObjectError(_) | Error::UserBannedError) => Ok(None),
        Err(e) => Err(e),
    }
}

impl ShareLinkJoined {
    pub(crate) fn is_for_collection(&self, post_collection_pk: i64) -> bool {
        self.share_link.fk_post_collection == Some(post_collection_pk)
    }

    pub(super) fn is_for_post(&self, post_pk: i64) -> bool {
        self.share_link.fk_post == Some(post_pk)
    }

    pub(super) async fn get_granted_post_pks(
        &self,
        post_pks: &[i64],
        connection: &mut AsyncPgConnection,
    ) -> Result<Vec<i64>, Error> {
        if let Some(post_collection_pk) = self.share_link.fk_post_collection {
            perms::filter_posts_readable_in_collection(
                connection,
                &self.create_user,
                post_collection_pk,
                post_pks,
            )
            .await
        } else {
            Ok(self
                .share_link
                .fk_post
                .filter(|pk| post_pks.contains(pk))
                .into_iter()
                .collect())
        }
    }

    pub(super) async fn get_post_read_user(
        self,
        post_pk: i64,
        connection: &mut AsyncPgConnection,
    ) -> Result<Option<User>, Error> {
        let post_pks = self.get_granted_post_pks(&[post_pk], connection).await?;
        Ok(post_pks.contains(&post_pk).then_some(self.create_user))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::get_system_user,
        query::{
            AccessFilter, QueryParametersFilter, compiler::dict::Scope, prepare_query_parameters,
        },
    };

    #[test]
    fn exactly_one_share_target() {
        assert!(ShareTarget::from_pks(None, None).is_err());
        assert!(ShareTarget::from_pks(Some(7), Some(7)).is_err());
        assert_eq!(
            ShareTarget::from_pks(Some(7), None),
            Ok(ShareTarget::Post(7))
        );
        assert_eq!(
            ShareTarget::from_pks(None, Some(7)),
            Ok(ShareTarget::Collection(7))
        );
    }

    #[test]
    fn edit_expiration_distinguishes_missing_null_and_timestamp() {
        let parse = |json: &str| {
            serde_json::from_str::<EditShareLinkRequest>(json)
                .unwrap()
                .expiration_timestamp
        };
        assert_eq!(parse("{}"), None);
        assert_eq!(parse(r#"{"unknown_field":true}"#), None);
        assert_eq!(parse(r#"{"expiration_timestamp":null}"#), Some(None));

        let timestamp = "2030-01-02T03:04:05Z".parse::<DateTime<Utc>>().unwrap();
        assert_eq!(
            parse(r#"{"expiration_timestamp":"2030-01-02T03:04:05Z"}"#),
            Some(Some(timestamp)),
        );
    }

    #[test]
    fn rejects_past_expiration() {
        assert!(validate_expiration(Some(Utc::now() - chrono::Duration::days(1))).is_err());
    }

    fn collection_link() -> ShareLinkJoined {
        let mut create_user = get_system_user();
        create_user.pk = 73;
        create_user.is_admin = false;
        ShareLinkJoined {
            share_link: ShareLink {
                pk: 1,
                token: String::new(),
                fk_post: None,
                fk_post_collection: Some(7),
                fk_create_user: create_user.pk,
                creation_timestamp: Utc::now(),
                expiration_timestamp: None,
                revoked: false,
            },
            create_user,
        }
    }

    #[test]
    fn collection_links_do_not_expand_other_search_scopes() {
        let link = collection_link();
        assert!(link.is_for_collection(7));
        assert!(!link.is_for_collection(8));
        assert!(!link.is_for_post(7));
        for scope in [Scope::Post, Scope::Collection, Scope::UserGroup] {
            let mut params =
                prepare_query_parameters(&QueryParametersFilter::default(), &None, &scope).unwrap();
            let condition = params.get_secure_query_condition;
            let expected = condition(None, &params, &mut vec![]);
            params.share_link = Some(link.clone());
            assert_eq!(condition(None, &params, &mut vec![]), expected);
        }
    }

    #[test]
    fn collection_links_extend_read_access_without_changing_the_caller() {
        let mut user = get_system_user();
        user.pk = 42;
        user.is_admin = false;
        let caller = Some(user);
        let mut params = prepare_query_parameters(
            &QueryParametersFilter::default(),
            &caller,
            &Scope::CollectionItem { collection_pk: 7 },
        )
        .unwrap();
        params.share_link = Some(collection_link());
        let condition = params.get_secure_query_condition;
        let mut ctes = vec![];
        let acl = condition(caller.as_ref(), &params, &mut ctes).unwrap();
        assert!(acl.contains("post.fk_create_user IN (42, 73)"));
        assert!(
            ctes.iter()
                .any(|cte| cte.contains("broker.fk_owner IN (42, 73)"))
        );
        assert_eq!(params.variables["current_user_key"], "42");

        params.access_filter = AccessFilter::Shared;
        ctes.clear();
        let acl = condition(caller.as_ref(), &params, &mut ctes).unwrap();
        assert!(acl.contains("post.public"));
        assert!(
            ctes.iter()
                .any(|cte| cte.contains("user_group_membership.fk_user IN (42, 73)"))
        );
        assert!(ctes.iter().any(|cte| cte.contains("broker.fk_owner = 73")));
        assert!(
            ctes.iter()
                .any(|cte| cte.contains("broker_access.fk_granted_user = 73"))
        );

        params.access_filter = AccessFilter::Own;
        assert_eq!(
            condition(caller.as_ref(), &params, &mut vec![]).unwrap(),
            "post.fk_create_user = 42"
        );
        params.access_filter = AccessFilter::All;
        params.writable_only = true;
        ctes.clear();
        let acl = condition(caller.as_ref(), &params, &mut ctes).unwrap();
        assert!(!acl.contains("73"));
        assert!(ctes.iter().all(|cte| !cte.contains("73")));
    }
}
