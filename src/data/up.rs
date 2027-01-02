use std::{ffi::OsStr, io, path::Path};

use bigdecimal::{BigDecimal, ToPrimitive};
use chrono::Utc;
use diesel::{OptionalExtension, QueryDsl, dsl::sum};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use futures::{TryStream, stream::IntoAsyncRead};
use s3::{Bucket, error::S3Error};
use uuid::Uuid;

use super::s3utils;
use crate::broker::is_broker_admin;
use crate::{
    acquire_db_connection, broker,
    data::encode::{
        hls::generate_hls_playlist, metadata::load_object_metadata,
        preview::generate_video_preview, thumb::generate_thumbnail,
    },
    diesel::{BoolExpressionMethods, ExpressionMethods},
    error::Error,
    model::{Broker, BrokerAccess, ObjectType, S3Object, User},
    run_serializable_transaction,
    schema::s3_object,
    task,
};

pub async fn upload_file<S>(
    broker: &Broker,
    user: &User,
    bucket: &Bucket,
    mut reader: s3utils::FileReader<IntoAsyncRead<S>>,
    content_type: String,
    filename: String,
    disable_hls_transcoding: Option<bool>,
) -> Result<(S3Object, bool), Error>
where
    S: TryStream<Error = std::io::Error> + Unpin,
    S::Ok: AsRef<[u8]>,
{
    let uuid = Uuid::new_v4();
    let object_key =
        if let Some(extension) = Path::new(&filename).extension().and_then(OsStr::to_str) {
            format!("{uuid}.{extension}")
        } else {
            uuid.to_string()
        };

    log::info!("Starting S3 upload for {object_key}");
    let status = match bucket
        .put_object_stream_builder(&object_key)
        .with_content_type(&content_type)
        .with_max_concurrent_chunks(1)
        .execute_stream(&mut reader)
        .await
    {
        Ok(status) => Ok(status),
        Err(S3Error::Io(e)) if e.kind() == io::ErrorKind::InvalidInput => {
            log::warn!(
                "Failed upload for object {object_key} because it does not match the provided Filebroker-Upload-Size header",
            );
            Err(Error::InvalidUploadSizeError)
        }
        Err(e) => Err(e.into()),
    }?;
    if status.status_code() >= 300 {
        return Err(Error::S3ResponseError(status.status_code()));
    }
    log::info!("Finished S3 upload for {object_key}");

    let digest = reader.hasher.finish();
    let hash = data_encoding::HEXUPPER.encode(digest.as_ref());

    let mut connection = acquire_db_connection().await?;

    if broker.remove_duplicate_files {
        let existing_object = s3_object::table
            .filter(
                s3_object::sha256_hash
                    .eq(&hash)
                    .and(s3_object::fk_broker.eq(broker.pk))
                    .and(s3_object::object_type.eq(ObjectType::Original)),
            )
            .limit(1)
            .get_result::<S3Object>(&mut connection)
            .await
            .optional()
            .map_err(|e| Error::QueryError(e.to_string()))?;

        if let Some(existing_object) = existing_object {
            // don't hold on to db connection while waiting for deletion
            drop(connection);
            log::info!(
                "Found existing object {} with same hash as new object {object_key}, going to delete new object",
                existing_object.object_key,
            );
            match bucket.delete_object(&object_key).await {
                Ok(delete_response) => {
                    let status_code = delete_response.status_code();
                    if status_code < 300 {
                        // existing object found and deletion of new object succeeded -> return existing object
                        return Ok((existing_object, true));
                    } else {
                        log::error!(
                            "Deleting object {object_key} for existing hash {} failed with status code {status_code}. Going to use new object.",
                            hash,
                        );
                    }
                }
                Err(e) => {
                    log::error!(
                        "Deleting object {object_key} for existing hash {} failed with error {e}. Going to use new object.",
                        hash,
                    );
                }
            }

            connection = acquire_db_connection().await?;
        }
    }

    let is_video = content_type.starts_with("video/");
    let broker_hls_enabled = broker.hls_enabled;
    let hls_transcoding_disabled = disable_hls_transcoding.unwrap_or(false);

    let source_filename = if filename.len() > 255 {
        None
    } else {
        Some(filename)
    };

    let mime_type = content_type.clone();
    let inserted_s3_object = run_serializable_transaction(&mut connection, async |connection| {
        if broker.fk_owner != user.pk {
            check_broker_quota_usage(broker, user, reader.file_size, connection).await?;
        }

        let inserted_object = diesel::insert_into(s3_object::table)
            .values(&S3Object {
                object_key: object_key.clone(),
                sha256_hash: Some(hash),
                size_bytes: reader.file_size as i64,
                mime_type,
                fk_broker: broker.pk,
                fk_uploader: user.pk,
                thumbnail_object_key: None,
                creation_timestamp: Utc::now(),
                filename: source_filename,
                hls_master_playlist: None,
                hls_disabled: hls_transcoding_disabled,
                hls_locked_at: None,
                thumbnail_locked_at: None,
                hls_fail_count: None,
                thumbnail_fail_count: None,
                thumbnail_disabled: false,
                metadata_locked_at: None,
                metadata_fail_count: None,
                derived_from: None,
                preview_object_key: None,
                preview_locked_at: None,
                preview_fail_count: None,
                preview_disabled: false,
                object_type: ObjectType::Original,
            })
            .get_result::<S3Object>(connection)
            .await?;

        Ok(inserted_object)
    })
    .await;

    let s3_object = match inserted_s3_object {
        Ok(s3_object) => s3_object,
        Err(Error::QuotaExceededError(quota, remaining_quota)) => {
            log::warn!(
                "User {} exceeded quota for broker {} after completed upload of {object_key}, going to delete object",
                user.pk,
                broker.pk,
            );
            match bucket.delete_object(&object_key).await {
                Ok(delete_response) => {
                    let status_code = delete_response.status_code();
                    if status_code >= 300 {
                        log::error!(
                            "Deleting object {object_key} for user {} failed with status code {status_code}",
                            user.pk,
                        );
                    }
                }
                Err(e) => {
                    log::error!(
                        "Deleting object {object_key} for user {} failed with error {e}",
                        user.pk,
                    );
                }
            }
            return Err(Error::QuotaExceededError(quota, remaining_quota));
        }
        Err(e) => return Err(e),
    };

    let path = s3_object.object_key.clone();
    let bucket_owned = bucket.clone();
    let broker_owned = broker.clone();
    let user_owned = user.clone();
    task::spawn_background_task(async move {
        if let Err(e) = generate_thumbnail(
            bucket_owned,
            path.clone(),
            uuid,
            content_type,
            broker_owned,
            user_owned,
            false,
        )
        .await
        {
            log::error!("Failed to generate thumbnail for '{path}': {e}");
        }
    });

    let path = s3_object.object_key.clone();
    task::spawn_background_task(async move {
        if let Err(e) = load_object_metadata(path.clone(), false).await {
            log::error!("Failed to load metadata for '{path}': {e}");
        }
    });

    if is_video {
        let source = s3_object.clone();
        let bucket = bucket.clone();
        task::spawn_background_task(async move {
            if let Err(e) = generate_video_preview(&bucket, &source, uuid, false).await {
                log::error!(
                    "Failed to generate video preview for '{}': {e}",
                    source.object_key
                );
            }
        });
    }

    let path = s3_object.object_key.clone();
    let bucket_owned = bucket.clone();
    let broker_owned = broker.clone();
    let user_owned = user.clone();
    if is_video && broker_hls_enabled && !hls_transcoding_disabled {
        task::spawn_background_task(async move {
            if let Err(e) = generate_hls_playlist(
                bucket_owned,
                path.clone(),
                uuid,
                broker_owned,
                user_owned,
                false,
            )
            .await
            {
                log::error!("Error occurred transcoding video '{path}' to HLS: {e}");
            }
        });
    }

    Ok((s3_object, false))
}

pub async fn check_broker_quota_usage(
    broker: &Broker,
    user: &User,
    upload_size: usize,
    connection: &mut AsyncPgConnection,
) -> Result<(), Error> {
    if broker.fk_owner == user.pk {
        return Ok(());
    }
    if is_broker_admin(broker.pk, user, connection).await? {
        return Ok(());
    }

    if broker.disable_uploads {
        return Err(Error::BrokerDisabledError(broker.pk));
    }

    if let Some(total_quota) = broker.total_quota {
        let total_used_quota = s3_object::table
            .select(sum(s3_object::size_bytes))
            .filter(s3_object::fk_broker.eq(broker.pk))
            .get_result::<Option<BigDecimal>>(connection)
            .await?
            .unwrap_or_default();

        let total_used_quota =
            total_used_quota
                .to_u128()
                .ok_or(Error::InternalError(String::from(
                    "Used quota cannot be converted to u128",
                )))?;

        if total_used_quota + upload_size as u128 > total_quota as u128 {
            // don't share total usage and quota with non-admin users, just report broker as disabled if the total_quota is exceeded
            return Err(Error::BrokerDisabledError(broker.pk));
        }
    }

    let access: BrokerAccess = broker::get_applicable_broker_access(broker.pk, user.pk, connection)
        .await?
        .ok_or(Error::InaccessibleObjectError(broker.pk))?;

    if let Some(quota) = access.quota {
        let used_quota =
            broker::get_broker_quota_used_by_user(broker.pk, user.pk, connection).await?;

        if used_quota + upload_size as u128 > quota as u128 {
            return Err(Error::QuotaExceededError(
                quota,
                quota - used_quota.to_i64().unwrap_or(0),
            ));
        }
    }

    Ok(())
}
