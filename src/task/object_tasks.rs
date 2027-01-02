use crate::data::create_bucket;
use crate::data::encode::{
    SUBMITTED_HLS_TRANSCODINGS, VIDEO_PREVIEW_SEMAPHORE, VIDEO_TRANSCODE_SEMAPHORE,
};
use crate::data::encode::{
    hls::generate_hls_playlist, metadata::load_object_metadata, preview::generate_video_preview,
    thumb::generate_thumbnail,
};
use crate::error::Error;
use crate::model::{Broker, DeferredS3ObjectDeletion, S3Object, User};
use crate::schema::{broker, deferred_s3_object_deletion, registered_user};
use crate::task::{
    DISABLE_GENERATE_MISSING_HLS_STREAMS, DISABLE_GENERATE_MISSING_THUMBNAILS,
    DISABLE_GENERATE_MISSING_VIDEO_PREVIEWS, DISABLE_LOAD_MISSING_METADATA, IS_SHUTDOWN,
    LockedObjectsTaskSentinel,
};
use crate::{acquire_db_connection, retry_on_serialization_failure, run_serializable_transaction};
use diesel::sql_types::{Array, BigInt, VarChar};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use s3::Bucket;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::runtime::Handle;
use uuid::Uuid;

#[allow(clippy::await_holding_lock)] // allow SUBMITTED_HLS_TRANSCODINGS to be held while waiting for query to load relevant objects
pub fn generate_missing_hls_streams(tokio_handle: Handle) -> Result<(), Error> {
    if *DISABLE_GENERATE_MISSING_HLS_STREAMS {
        log::info!("generate_missing_hls_streams disabled");
        return Ok(());
    }
    tokio_handle.block_on(async {
        log::debug!("Waiting to acquire permit to start HLS transcoding");
        let _semaphore = VIDEO_TRANSCODE_SEMAPHORE.acquire().await
            .map_err(|_| Error::CancellationError)?;

        loop {
            let mut connection = acquire_db_connection().await?;

            let submitted_hls_transcodings_guard = SUBMITTED_HLS_TRANSCODINGS.lock();
            let submitted_hls_transcodings = submitted_hls_transcodings_guard.iter().collect::<Vec<_>>();
            let relevant_objects = run_serializable_transaction(&mut connection, async |connection| {
                diesel::sql_query("
                    WITH relevant_s3objects AS(
                        SELECT * FROM s3_object AS obj
                        WHERE NOT hls_disabled
                        AND NOT(obj.object_key = ANY($1))
                        AND hls_master_playlist IS NULL
                        AND mime_type ILIKE 'video/%'
                        AND hls_locked_at IS NULL
                        AND EXISTS(SELECT * FROM post WHERE s3_object = obj.object_key)
                        AND EXISTS(SELECT * FROM broker WHERE pk = obj.fk_broker AND hls_enabled)
                        AND NOT EXISTS(SELECT * FROM s3_object WHERE thumbnail_object_key = obj.object_key)
                        AND NOT EXISTS(SELECT * FROM hls_stream WHERE stream_playlist = obj.object_key OR stream_file = obj.object_key OR master_playlist = obj.object_key)
                        AND (hls_fail_count IS NULL OR hls_fail_count < 3)
                        ORDER BY hls_fail_count ASC NULLS FIRST, creation_timestamp ASC
                        LIMIT 25
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE s3_object SET hls_locked_at = NOW() WHERE hls_locked_at IS NULL AND object_key IN(SELECT object_key FROM relevant_s3objects) RETURNING *;
                ")
                .bind::<Array<VarChar>, _>(submitted_hls_transcodings)
                .load::<S3Object>(connection)
                .await
                .map_err(retry_on_serialization_failure)
            }).await?;
            drop(submitted_hls_transcodings_guard);
            drop(connection);

            if relevant_objects.is_empty() {
                break;
            }

            let _sentinel = LockedObjectsTaskSentinel::new(
                "hls_locked_at",
                relevant_objects
                    .iter()
                    .map(|o| o.object_key.clone())
                    .collect::<Vec<String>>(),
                &tokio_handle,
            ).await;

            log::info!(
                "Found {} objects with missing HLS playlists",
                relevant_objects.len()
            );
            for object in relevant_objects {
                if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                    log::warn!("Stopping task generate_missing_hls_streams because the task pool is shutting down");
                    return Ok(());
                }
                let mut connection = acquire_db_connection().await?;

                let (bucket, broker, user) =
                    match load_object_relations(object.fk_broker, object.fk_uploader, &mut connection).await {
                        Ok(res) => res,
                        Err(e) => {
                            log::error!("Failed to load data for {}: {e}", object.object_key);
                            continue;
                        }
                    };
                drop(connection);

                let file_id = match Path::new(&object.object_key)
                    .file_stem()
                    .map(|o| o.to_string_lossy().to_string())
                {
                    Some(file_id) => match Uuid::parse_str(&file_id) {
                        Ok(uuid) => uuid,
                        Err(e) => {
                            log::error!("Failed to get file stem for object key '{}': {e}", object.object_key);
                            continue;
                        }
                    },
                    None => {
                        log::error!("Failed to get file stem for object key '{}'", object.object_key);
                        continue;
                    }
                };

                if let Err(e) = generate_hls_playlist(
                    bucket,
                    object.object_key.clone(),
                    file_id,
                    broker,
                    user,
                    true,
                ).await {
                    log::error!("Failed HLS transcoding of object {}: {e}", object.object_key);
                    if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                        log::warn!("Stopping task generate_missing_hls_streams because the task pool is shutting down");
                        return Ok(());
                    }
                    if let Ok(mut connection) = acquire_db_connection().await
                        && let Err(e) = diesel::sql_query("UPDATE s3_object SET hls_fail_count = coalesce(hls_fail_count, 0) + 1 WHERE object_key = $1")
                        .bind::<VarChar, _>(&object.object_key)
                        .execute(&mut connection).await {
                        log::error!("Failed to increment hls_fail_count: {e}");
                    }
                } else {
                    log::info!("Generated missing HLS stream for object {}", object.object_key);
                }
            }
        }

        Ok(())
    })
}

pub fn generate_missing_video_previews(tokio_handle: Handle) -> Result<(), Error> {
    if *DISABLE_GENERATE_MISSING_VIDEO_PREVIEWS {
        log::info!("generate_missing_video_previews disabled");
        return Ok(());
    }

    tokio_handle.block_on(async {
        // Advance by primary key so a failed video is attempted only once per run.
        let mut last_key = String::new();
        while !IS_SHUTDOWN.load(Ordering::Relaxed) {
            let mut connection = acquire_db_connection().await?;
            let batch_size = VIDEO_PREVIEW_SEMAPHORE.available_permits().clamp(1, 25) as i64;
            let objects = run_serializable_transaction(&mut connection, async |connection| {
                diesel::sql_query("
                    WITH candidates AS (
                        SELECT obj.object_key FROM s3_object obj
                        WHERE obj.object_key > $1
                          AND obj.object_type = 'original'
                          AND obj.mime_type LIKE 'video/%'
                          AND NOT obj.preview_disabled
                          AND obj.preview_object_key IS NULL
                          AND obj.preview_locked_at IS NULL
                          AND (obj.preview_fail_count IS NULL OR obj.preview_fail_count < 3)
                          AND EXISTS (SELECT 1 FROM post WHERE s3_object = obj.object_key)
                        ORDER BY obj.object_key
                        LIMIT $2
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE s3_object SET preview_locked_at = NOW()
                    WHERE object_key IN (SELECT object_key FROM candidates)
                    RETURNING *")
                    .bind::<VarChar, _>(&last_key)
                    .bind::<BigInt, _>(batch_size)
                    .load::<S3Object>(connection)
                    .await
                    .map_err(retry_on_serialization_failure)
            }).await?;
            drop(connection);

            let Some(max_key) = objects.iter().map(|obj| &obj.object_key).max() else {
                break;
            };
            last_key.clone_from(max_key);
            let _locks = LockedObjectsTaskSentinel::new(
                "preview_locked_at",
                objects.iter().map(|obj| obj.object_key.clone()).collect(),
                &tokio_handle,
            ).await;

            log::info!("Generating {} missing video previews", objects.len());
            let results = futures::future::join_all(objects.iter().map(generate_missing_video_preview)).await;
            for (object, result) in objects.iter().zip(results) {
                if let Err(e) = result {
                    log::error!("Failed to generate video preview for {}: {e}", object.object_key);
                    if !IS_SHUTDOWN.load(Ordering::Relaxed) {
                        let mut connection = acquire_db_connection().await?;
                        diesel::sql_query("UPDATE s3_object SET preview_fail_count = COALESCE(preview_fail_count, 0) + 1 WHERE object_key = $1")
                            .bind::<VarChar, _>(&object.object_key)
                            .execute(&mut connection).await?;
                    }
                }
            }
        }
        Ok(())
    })
}

async fn generate_missing_video_preview(object: &S3Object) -> Result<(), Error> {
    if IS_SHUTDOWN.load(Ordering::Relaxed) {
        return Ok(());
    }
    let file_id = Path::new(&object.object_key)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .and_then(|stem| Uuid::parse_str(stem).ok())
        .ok_or_else(|| {
            Error::InvalidFileError(format!("Invalid video object key: {}", object.object_key))
        })?;
    let mut connection = acquire_db_connection().await?;
    let (bucket, _) = load_object_broker(object.fk_broker, &mut connection).await?;
    drop(connection);
    generate_video_preview(&bucket, object, file_id, true).await
}

pub fn generate_missing_thumbnails(tokio_handle: Handle) -> Result<(), Error> {
    if *DISABLE_GENERATE_MISSING_THUMBNAILS {
        log::info!("generate_missing_thumbnails disabled");
        return Ok(());
    }
    tokio_handle.block_on(async {
        loop {
            let mut connection = acquire_db_connection().await?;

            let relevant_objects = run_serializable_transaction(&mut connection, async |connection| {
                diesel::sql_query("
                    WITH relevant_s3objects AS(
                        SELECT * FROM s3_object AS obj
                        WHERE NOT thumbnail_disabled
                        AND thumbnail_object_key IS NULL
                        AND (mime_type ILIKE 'video/%' OR mime_type ILIKE 'image/%' OR mime_type ILIKE 'audio/%')
                        AND thumbnail_locked_at IS NULL
                        AND NOT (object_key LIKE 'thumb_%')
                        AND EXISTS(SELECT * FROM post WHERE s3_object = obj.object_key)
                        AND NOT EXISTS(SELECT * FROM s3_object WHERE thumbnail_object_key = obj.object_key)
                        AND NOT EXISTS(SELECT * FROM hls_stream WHERE stream_playlist = obj.object_key OR stream_file = obj.object_key OR master_playlist = obj.object_key)
                        AND (thumbnail_fail_count IS NULL OR thumbnail_fail_count < 3)
                        ORDER BY thumbnail_fail_count ASC NULLS FIRST, creation_timestamp ASC
                        LIMIT 100
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE s3_object SET thumbnail_locked_at = NOW() WHERE thumbnail_locked_at IS NULL AND object_key IN(SELECT object_key FROM relevant_s3objects) RETURNING *;
                ")
                .load::<S3Object>(connection)
                .await
                .map_err(retry_on_serialization_failure)
            }).await?;
            drop(connection);

            if relevant_objects.is_empty() {
                break;
            }

            let _sentinel = LockedObjectsTaskSentinel::new(
                "thumbnail_locked_at",
                relevant_objects
                    .iter()
                    .map(|o| o.object_key.clone())
                    .collect::<Vec<String>>(),
                &tokio_handle,
            ).await;

            log::info!(
                "Found {} objects with missing thumbnails",
                relevant_objects.len()
            );
            for object in relevant_objects {
                if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                    log::warn!("Stopping task generate_missing_thumbnails because the task pool is shutting down");
                    return Ok(());
                }
                let mut connection = acquire_db_connection().await?;

                let (bucket, broker, user) =
                    match load_object_relations(object.fk_broker, object.fk_uploader, &mut connection).await {
                        Ok(res) => res,
                        Err(e) => {
                            log::error!("Failed to load data for {}: {e}", object.object_key);
                            continue;
                        }
                    };
                drop(connection);

                let file_id = match Path::new(&object.object_key)
                    .file_stem()
                    .map(|o| o.to_string_lossy().to_string())
                {
                    Some(file_id) => match Uuid::parse_str(&file_id) {
                        Ok(uuid) => uuid,
                        Err(e) => {
                            log::error!("Failed to get file stem for object key '{}': {e}", object.object_key);
                            continue;
                        }
                    },
                    None => {
                        log::error!("Failed to get file stem for object key '{}'", object.object_key);
                        continue;
                    }
                };

                if let Err(e) = generate_thumbnail(
                    bucket,
                    object.object_key.clone(),
                    file_id,
                    object.mime_type,
                    broker,
                    user,
                    true,
                ).await {
                    log::error!("Failed generating thumbnail for object {}: {e}", object.object_key);
                    if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                        log::warn!("Stopping task generate_missing_thumbnails because the task pool is shutting down");
                        return Ok(());
                    }
                    if let Ok(mut connection) = acquire_db_connection().await
                        && let Err(e) = diesel::sql_query("UPDATE s3_object SET thumbnail_fail_count = coalesce(thumbnail_fail_count, 0) + 1 WHERE object_key = $1")
                        .bind::<VarChar, _>(&object.object_key)
                        .execute(&mut connection).await {
                        log::error!("Failed to increment thumbnail_fail_count: {e}");
                    }
                } else {
                    log::info!("Generated missing thumbnail for object {}", object.object_key);
                }
            }
        }

        Ok(())
    })
}

pub fn load_missing_object_metadata(tokio_handle: Handle) -> Result<(), Error> {
    if *DISABLE_LOAD_MISSING_METADATA {
        log::info!("load_missing_object_metadata disabled");
        return Ok(());
    }

    tokio_handle.block_on(async {
        loop {
            let mut connection = acquire_db_connection().await?;
            let relevant_objects = run_serializable_transaction(&mut connection, async |connection| {
                diesel::sql_query("
                    WITH relevant_s3objects AS(
                        SELECT * FROM s3_object AS obj
                        WHERE NOT EXISTS(SELECT * FROM s3_object_metadata WHERE object_key = obj.object_key AND loaded)
                        AND metadata_locked_at IS NULL
                        AND NOT (object_key LIKE 'thumb_%')
                        AND EXISTS(SELECT * FROM post WHERE s3_object = obj.object_key)
                        AND NOT EXISTS(SELECT * FROM s3_object WHERE thumbnail_object_key = obj.object_key)
                        AND NOT EXISTS(SELECT * FROM hls_stream WHERE stream_playlist = obj.object_key OR stream_file = obj.object_key OR master_playlist = obj.object_key)
                        AND (metadata_fail_count IS NULL OR metadata_fail_count < 3)
                        ORDER BY metadata_fail_count ASC NULLS FIRST, creation_timestamp ASC
                        LIMIT 100
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE s3_object SET metadata_locked_at = NOW() WHERE metadata_locked_at IS NULL AND object_key IN(SELECT object_key FROM relevant_s3objects) RETURNING *;
                ")
                .load::<S3Object>(connection)
                .await
                .map_err(retry_on_serialization_failure)
            }).await?;
            drop(connection);

            if relevant_objects.is_empty() {
                break;
            }

            let _sentinel = LockedObjectsTaskSentinel::new(
                "metadata_locked_at",
                relevant_objects
                    .iter()
                    .map(|o| o.object_key.clone())
                    .collect::<Vec<String>>(),
                &tokio_handle,
            ).await;

            log::info!("Found {} objects with missing metadata", relevant_objects.len());
            for object in relevant_objects {
                if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                    log::warn!("Stopping task load_missing_object_metadata because the task pool is shutting down");
                    return Ok(());
                }

                if let Err(e) = load_object_metadata(object.object_key.clone(), true).await {
                    log::error!("Failed to load metadata for object {}: {}", object.object_key, e);
                    if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                        log::warn!("Stopping task load_missing_object_metadata because the task pool is shutting down");
                        return Ok(());
                    }
                    if let Ok(mut connection) = acquire_db_connection().await
                        && let Err(e) = diesel::sql_query("UPDATE s3_object SET metadata_fail_count = coalesce(metadata_fail_count, 0) + 1 WHERE object_key = $1")
                        .bind::<VarChar, _>(&object.object_key)
                        .execute(&mut connection).await {
                        log::error!("Failed to increment metadata_fail_count: {e}");
                    }
                } else {
                    log::info!("Loaded missing metadata for object {}", object.object_key);
                }
            }
        }

        Ok(())
    })
}

async fn load_object_broker(
    broker_pk: i64,
    connection: &mut AsyncPgConnection,
) -> Result<(Bucket, Broker), Error> {
    let broker = broker::table
        .filter(broker::pk.eq(broker_pk))
        .get_result::<Broker>(connection)
        .await?;

    let bucket = create_bucket(
        &broker.bucket,
        &broker.endpoint,
        &broker.access_key,
        &broker.secret_key,
        broker.is_aws_region,
    )?;

    Ok((bucket, broker))
}

async fn load_object_relations(
    broker_pk: i64,
    user_pk: i64,
    connection: &mut AsyncPgConnection,
) -> Result<(Bucket, Broker, User), Error> {
    let (bucket, broker) = load_object_broker(broker_pk, connection).await?;
    let user = registered_user::table
        .filter(registered_user::pk.eq(user_pk))
        .get_result::<User>(connection)
        .await?;

    Ok((bucket, broker, user))
}

pub fn execute_deferred_s3_object_deletions(tokio_handle: Handle) -> Result<(), Error> {
    tokio_handle.block_on(async {
        loop {
            let mut connection = acquire_db_connection().await?;
            let deferred_deletions = run_serializable_transaction(&mut connection, async |connection| {
                diesel::sql_query("
                    WITH relevant_s3_object_deletions AS(
                        SELECT * FROM deferred_s3_object_deletion
                        WHERE locked_at IS NULL
                        AND (fail_count IS NULL OR fail_count < 3)
                        LIMIT 50
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE deferred_s3_object_deletion SET locked_at = NOW() WHERE locked_at IS NULL AND object_key IN(SELECT object_key FROM relevant_s3_object_deletions) RETURNING *;
                ")
                .load::<DeferredS3ObjectDeletion>(connection)
                .await
                .map_err(retry_on_serialization_failure)
            }).await?;
            drop(connection);

            if deferred_deletions.is_empty() {
                break;
            }

            log::info!("Found {} s3 objects to delete", deferred_deletions.len());

            let _sentinel = LockedObjectsTaskSentinel::new_for_table(
                "locked_at",
                "deferred_s3_object_deletion",
                deferred_deletions
                    .iter()
                    .map(|o| o.object_key.clone())
                    .collect::<Vec<String>>(),
                &tokio_handle,
            ).await;

            for deferred_deletion in deferred_deletions {
                if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                    log::warn!("Stopping task execute_deferred_s3_object_deletions because the task pool is shutting down");
                    return Ok(());
                }
                let mut connection = acquire_db_connection().await?;
                let broker = broker::table
                    .filter(broker::pk.eq(deferred_deletion.fk_broker))
                    .get_result::<Broker>(&mut connection)
                    .await?;

                let bucket = create_bucket(
                    &broker.bucket,
                    &broker.endpoint,
                    &broker.access_key,
                    &broker.secret_key,
                    broker.is_aws_region,
                )?;

                match bucket.delete_object(&deferred_deletion.object_key).await {
                    Ok(response) if response.status_code() < 300 => {
                        log::info!("Deleted object {} from broker {} (s3 bucket {})", deferred_deletion.object_key, broker.pk, broker.bucket);
                        if let Err(e) = diesel::delete(deferred_s3_object_deletion::table)
                            .filter(deferred_s3_object_deletion::object_key.eq(&deferred_deletion.object_key))
                            .execute(&mut connection)
                            .await {
                            log::error!("Failed to delete deferred_s3_object_deletion for object {} after successful deletion with error: {e}", deferred_deletion.object_key);
                        }
                    }
                    Ok(response) => {
                        if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                            log::warn!("Stopping task execute_deferred_s3_object_deletions because the task pool is shutting down");
                            return Ok(());
                        }
                        log::error!("Failed to delete object {} from s3 with status code {}", deferred_deletion.object_key, response.status_code());
                        if let Err(e) = diesel::sql_query("UPDATE deferred_s3_object_deletion SET fail_count = coalesce(fail_count, 0) + 1 WHERE object_key = $1")
                            .bind::<VarChar, _>(&deferred_deletion.object_key)
                            .execute(&mut connection).await {
                            log::error!("Failed to increment fail_count: {e}");
                        }
                    }
                    Err(e) => {
                        if AtomicBool::load(&IS_SHUTDOWN, Ordering::Relaxed) {
                            log::warn!("Stopping task execute_deferred_s3_object_deletions because the task pool is shutting down");
                            return Ok(());
                        }
                        log::error!("Failed to delete object {} from s3 with error: {e}", deferred_deletion.object_key);
                        if let Err(e) = diesel::sql_query("UPDATE deferred_s3_object_deletion SET fail_count = coalesce(fail_count, 0) + 1 WHERE object_key = $1")
                            .bind::<VarChar, _>(&deferred_deletion.object_key)
                            .execute(&mut connection).await {
                            log::error!("Failed to increment fail_count: {e}");
                        }
                    }
                }
            }
        }

        Ok(())
    })
}
