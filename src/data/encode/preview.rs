use super::{NETWORK_IO_TIMEOUT_US, VIDEO_PREVIEW_SEMAPHORE, probe};
use crate::error::{Error, TransactionRuntimeError};
use crate::model::{ObjectType, S3Object, VideoPreviewSprite};
use crate::schema::{s3_object, video_preview_sprite};
use crate::task::LockedObjectsTaskSentinel;
use crate::util::{format_duration, join_api_url};
use crate::{acquire_db_connection, run_serializable_transaction};
use chrono::Utc;
use diesel::ExpressionMethods;
use diesel_async::RunQueryDsl;
use s3::Bucket;
use std::{fmt::Write, path::Path};
use tokio::process::Command;
use uuid::Uuid;

const WIDTH: u64 = 320;
const HEIGHT: u64 = 180;
const GRID: u64 = 5;
const TILES_PER_SHEET: u64 = GRID * GRID;
const INTERVAL_SECS: u64 = 2;
const INTERVAL_MS: u64 = INTERVAL_SECS * 1000;

/// Generate a WebVTT index and WebP sprite sheets directly from the original video.
/// Only set `preview_lock_acquired` when the caller maintains the database lock.
/// Both callers acquire a semaphore permit here.
pub async fn generate_video_preview(
    bucket: &Bucket,
    source: &S3Object,
    file_id: Uuid,
    preview_lock_acquired: bool,
) -> Result<(), Error> {
    if source.preview_disabled
        || source.preview_object_key.is_some()
        || !matches!(source.object_type, ObjectType::Original)
        || !probe::content_type_is_video(&source.mime_type)
    {
        return Ok(());
    }

    let source_key = &source.object_key;
    log::debug!("Waiting to acquire permit to generate video preview for {source_key}");
    let _permit = VIDEO_PREVIEW_SEMAPHORE
        .acquire()
        .await
        .map_err(|_| Error::CancellationError)?;
    let _lock = if preview_lock_acquired {
        None
    } else {
        let Some(lock) = LockedObjectsTaskSentinel::acquire_with_condition(
            "preview_locked_at",
            "preview_object_key IS NULL AND NOT preview_disabled",
            source.object_key.clone(),
        )
        .await?
        else {
            log::debug!(
                "Skipping video preview for {source_key} because it is locked or no longer eligible"
            );
            return Ok(());
        };
        Some(lock)
    };

    log::info!("Starting video preview generation for {source_key}");
    let start_time = std::time::Instant::now();
    let url = join_api_url(["get-object", source_key])?;
    let duration = probe::get_object_duration(url.as_str()).await?.duration_sec;
    let duration_ms = (f64::from(duration) * 1000.0).round() as u64;
    if !duration.is_finite() || duration_ms == 0 {
        return Err(Error::FfmpegProcessError(format!(
            "Invalid video duration for {}",
            source.object_key
        )));
    }

    let tiles = duration_ms.div_ceil(INTERVAL_MS);
    let index = build_index(duration_ms)?;
    let dir = tempfile::tempdir().map_err(|e| Error::IoError(e.to_string()))?;
    log::debug!("Generating {tiles} preview tiles for {source_key}");
    generate_sheets(url.as_str(), dir.path(), tiles).await?;

    let prefix = format!("{file_id}/previews");
    let index_key = format!("{prefix}/index.vtt");
    let mut objects = Vec::new();
    let mut sprites = Vec::new();
    let result = async {
        for sheet in 0..tiles.div_ceil(TILES_PER_SHEET) {
            let name = format!("{sheet}.webp");
            let bytes = tokio::fs::read(dir.path().join(&name))
                .await
                .map_err(|e| Error::IoError(format!("Failed to read preview sheet {name}: {e}")))?;
            let key = format!("{prefix}/{name}");
            sprites.push(VideoPreviewSprite {
                sprite_object_key: key.clone(),
                preview_object_key: index_key.clone(),
            });
            let object = objects.push_mut(preview_object(
                source,
                key,
                ObjectType::PreviewSprite,
                "image/webp",
                bytes.len(),
            ));
            upload(bucket, object, &bytes).await?;
        }
        let object = objects.push_mut(preview_object(
            source,
            index_key.clone(),
            ObjectType::PreviewIndex,
            "text/vtt",
            index.len(),
        ));
        upload(bucket, object, index.as_bytes()).await?;
        persist(source_key, &index_key, &objects, &sprites).await
    }
    .await;

    // Track each PUT before sending it, since a timeout can leave an object in S3.
    if let Err(e) = result {
        log::warn!(
            "Cleaning up video preview objects for {source_key} after upload or persistence failed: {e}"
        );
        for object in objects {
            let key = object.object_key;
            match bucket.delete_object(&key).await {
                Ok(response) if response.status_code() >= 300 && response.status_code() != 404 => {
                    log::error!(
                        "Failed to clean up preview object {key}: HTTP {}",
                        response.status_code()
                    )
                }
                Err(e) => log::error!("Failed to clean up preview object {key}: {e}"),
                _ => {}
            }
        }
        return Err(e);
    }

    log::info!(
        "Completed video preview generation for {source_key} after {} ({tiles} tiles across {} sprite sheets)",
        format_duration(start_time.elapsed()),
        sprites.len()
    );
    Ok(())
}

async fn generate_sheets(url: &str, dir: &Path, tiles: u64) -> Result<(), Error> {
    // Round up to select the frame at the start of each interval. Hold the final frame
    // if the container (e.g. its audio track) lasts longer than the video stream.
    let filter = format!(
        "fps=1/{INTERVAL_SECS}:start_time=0:round=up,\
         scale={WIDTH}:{HEIGHT}:force_original_aspect_ratio=decrease:force_divisible_by=2:reset_sar=1,\
         pad={WIDTH}:{HEIGHT}:(ow-iw)/2:(oh-ih)/2,\
         tpad=stop_mode=clone:stop=-1,trim=end_frame={tiles},tile={GRID}x{GRID}"
    );
    let output = Command::new("ffmpeg")
        .kill_on_drop(true)
        .current_dir(dir)
        .args([
            "-nostdin",
            "-v",
            "error",
            "-xerror",
            "-rw_timeout",
            NETWORK_IO_TIMEOUT_US,
            "-i",
            url,
            "-map",
            "0:V:0",
            "-vf",
            &filter,
            "-c:v",
            "libwebp",
            "-quality",
            "80",
            "-fps_mode",
            "passthrough",
            "-f",
            "image2",
            "-start_number",
            "0",
            "%d.webp",
        ])
        .output()
        .await
        .map_err(|e| Error::FfmpegProcessError(e.to_string()))?;
    if !output.status.success() {
        return Err(Error::FfmpegProcessError(format!(
            "ffmpeg preview generation failed with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(())
}

fn timestamp(ms: u64) -> String {
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        ms / 3_600_000,
        ms / 60_000 % 60,
        ms / 1000 % 60,
        ms % 1000
    )
}

fn build_index(duration_ms: u64) -> Result<String, Error> {
    let mut index = String::from("WEBVTT\n\n");
    for tile in 0..duration_ms.div_ceil(INTERVAL_MS) {
        let start = tile * INTERVAL_MS;
        let sheet = tile / TILES_PER_SHEET;
        let x = tile % GRID * WIDTH;
        let y = tile / GRID % GRID * HEIGHT;
        let end = (start + INTERVAL_MS).min(duration_ms);
        writeln!(
            index,
            "{} --> {}\n{sheet}.webp#xywh={x},{y},{WIDTH},{HEIGHT}\n",
            timestamp(start),
            timestamp(end)
        )
        .unwrap();
        // Keep generated indices within the size accepted by the presigning endpoint.
        if index.len() > 16 << 20 {
            return Err(Error::FfmpegProcessError(String::from(
                "Preview index exceeds 16MB",
            )));
        }
    }
    Ok(index)
}

fn preview_object(
    source: &S3Object,
    key: String,
    object_type: ObjectType,
    mime: &str,
    size: usize,
) -> S3Object {
    S3Object {
        object_key: key,
        sha256_hash: None,
        size_bytes: size as i64,
        mime_type: mime.to_owned(),
        fk_broker: source.fk_broker,
        fk_uploader: source.fk_uploader,
        thumbnail_object_key: None,
        creation_timestamp: Utc::now(),
        filename: None,
        hls_master_playlist: None,
        hls_disabled: true,
        hls_locked_at: None,
        thumbnail_locked_at: None,
        hls_fail_count: None,
        thumbnail_fail_count: None,
        thumbnail_disabled: true,
        metadata_locked_at: None,
        metadata_fail_count: None,
        derived_from: Some(source.object_key.clone()),
        object_type,
        preview_object_key: None,
        preview_locked_at: None,
        preview_fail_count: None,
        preview_disabled: true,
    }
}

async fn upload(bucket: &Bucket, object: &S3Object, bytes: &[u8]) -> Result<(), Error> {
    let response = bucket
        .put_object_with_content_type(&object.object_key, bytes, &object.mime_type)
        .await?;
    if response.status_code() >= 300 {
        return Err(Error::S3ResponseError(response.status_code()));
    }
    Ok(())
}

async fn persist(
    source_key: &str,
    index_key: &str,
    objects: &[S3Object],
    sprites: &[VideoPreviewSprite],
) -> Result<(), Error> {
    let mut connection = acquire_db_connection().await?;
    run_serializable_transaction(&mut connection, async |conn| {
        for chunk in objects.chunks(1000) {
            diesel::insert_into(s3_object::table)
                .values(chunk)
                .execute(conn)
                .await?;
        }
        diesel::insert_into(video_preview_sprite::table)
            .values(sprites)
            .execute(conn)
            .await?;
        let count = diesel::update(s3_object::table)
            .filter(s3_object::object_key.eq(source_key))
            .filter(s3_object::preview_object_key.is_null())
            .filter(s3_object::preview_disabled.eq(false))
            .set((
                s3_object::preview_object_key.eq(index_key),
                s3_object::preview_fail_count.eq(None::<i32>),
            ))
            .execute(conn)
            .await?;
        if count == 0 {
            return Err(TransactionRuntimeError::Rollback(Error::QueryError(
                format!("Source {source_key} no longer eligible for previews"),
            )));
        }
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_video_has_one_cue_ending_at_its_duration() {
        assert_eq!(
            build_index(375).unwrap(),
            "WEBVTT\n\n00:00:00.000 --> 00:00:00.375\n0.webp#xywh=0,0,320,180\n\n"
        );
    }

    #[test]
    fn preview_cues_wrap_at_row_and_sheet_boundaries() {
        let index = build_index(50_250).unwrap();
        let cues: Vec<_> = index.trim_end().split("\n\n").skip(1).collect();
        assert_eq!(cues.len(), 26);
        assert!(cues[4].ends_with("0.webp#xywh=1280,0,320,180"));
        assert!(cues[5].ends_with("0.webp#xywh=0,180,320,180"));
        assert!(cues[24].ends_with("0.webp#xywh=1280,720,320,180"));
        assert_eq!(
            cues[25],
            "00:00:50.000 --> 00:00:50.250\n1.webp#xywh=0,0,320,180"
        );
    }

    #[test]
    fn two_hours_end_on_the_last_tile_of_sheet_144() {
        let index = build_index(7_200_000).unwrap();
        assert_eq!(index.matches(" --> ").count(), 3600);
        assert!(
            index.ends_with("01:59:58.000 --> 02:00:00.000\n143.webp#xywh=1280,720,320,180\n\n")
        );
    }
}
