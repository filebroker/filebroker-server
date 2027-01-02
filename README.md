# filebroker

Publicly hosted on [filebroker.io](https://filebroker.io).

Server backend for the filebroker project featuring a warp api server and a docker-compose configuration to host
the api server, the react fronted, the postgres server and the nginx reverse proxy.

To host the filebroker-client frontend it should be installed to `../filebroker-client`.

## Dependencies

* Requires [ffmpeg](https://trac.ffmpeg.org/wiki/CompilationGuide) to generate thumbnails and transcode media, make sure to enable webp using `--enable-libwebp`
  * filebroker's [ffmpeg fork](https://github.com/filebroker/FFmpeg/tree/release/9.0) includes an improvement that writes 
    fragment duration to HLS fMP4 fragments, preventing Chromium based browsers from treating them as a livestream with unknown duration,
    which would enable low-delay mode with a much shallower decoded-frame buffer, causing high-bitrate content to stall frequently
* Requires [exiftool](https://exiftool.org/) for file metadata extraction

## Run
(check out the Setup & Configuration section for required configurations first)

#### Run the whole project in docker:
```bash
./scripts/deploy-local.sh --local-db
```
or if you bring your own postgres instance:
```bash
./scripts/deploy-local.sh
```

#### Or, if you just want to run the server bare-metal and run the web client separately
```bash
cargo run --features auto_migration
```
(the auto_migration feature runs DB migrations on startup)

Note that CORS is only enabled when running debug binaries (meaning `cargo run --release` won't enable CORS), which is
required when running the client locally without a reverse proxy. For local development, run the debug binaries of the
server with `cargo run` and start the client with `npm run start`, or run in docker to get a full local deployment.

## Setup & Configuration

The configuration is managed via the `.env` files, which need to be created in the root directory of this project:

The default `.env` file simply sets the port the API connects with to `8080`:

```text
FILEBROKER_API_PORT=8080
```

The `.env.secret` file contains secret passwords and tokens and must be created with at least the following variables:

```text
FILEBROKER_DATABASE_URL=postgres://postgres:postgres@localhost:5432/filebroker
FILEBROKER_JWT_SECRET=2344654432423
```

For the postgres container used by local docker deployments, these are also required

```text
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=filebroker
```

Use the optional `.env.local` file for local overrides and `.env.docker` for Docker-specific overrides.
For example, set the database hostname in `FILEBROKER_DATABASE_URL` to `localhost` in `.env.secret` and
to `filebroker-db` in `.env.docker` when using the Compose database.

| Startup method | Files read in order | When multiple files define the same variable |
| --- | --- | --- |
| Native Rust server (dotenvy) | `.env.local` → `.env.secret` → `.env` | First definition wins |
| Local and production deployment scripts (Docker Compose) | `.env` → `.env.secret` → `.env.local` → `.env.docker` | Last definition wins |

Both methods give `.env.local` priority over `.env.secret` and `.env`. For Docker, `.env.docker` overrides all three.
The Rust server preserves variables already set in its process environment and never reads `.env.docker` itself.

Both deployment scripts pass the files to Compose with `--env-file` for interpolation. Exported shell variables
take precedence over those files during interpolation. The Compose services also use `env_file` in the same
order to populate the container environment. Explicit service `environment` entries such as `FILEBROKER_API_PORT`
override `env_file` values. Running `docker compose` directly without the scripts or equivalent `--env-file`
flags uses only `.env` by default for interpolation.

The following variables are available:

`FILEBROKER_DATABASE_URL` (mandatory, string): URL of the postgres database, which uses the following format: `postgres://user_name:password@host_name:port/db_name`

`FILEBROKER_JWT_SECRET` (mandatory, u64): Secret unsigned 64 bit integer used to generate JWTs.

`FILEBROKER_API_PORT` (mandatory, u16): Port on which the API server listens. Both Compose configurations default to `8080`
and forward the same port on the Docker host to port `80` in the nginx container.
Both publish the port only on the host's IPv4 loopback interface (`127.0.0.1`).
For local development, open `http://localhost:8080` in the host browser, substituting your configured port.
In production, the host's edge nginx forwards requests to the container through this loopback port.
If you change the port, check the reverse proxy upstream and any explicit `FILEBROKER_HOST_BASE_PATH` setting.

`FILEBROKER_MAX_DB_CONNECTIONS` (optional, non-zero usize): Maximum size of the DB connection pool, defaults to 25.

`FILEBROKER_CERT_PATH` (optional, string): Path to the SSL cert file for HTTPS.

`FILEBROKER_KEY_PATH` (optional, string): Path to the SSL key file for HTTPS, must be set if `FILEBROKER_CERT_PATH` is set.

`FILEBROKER_API_BASE_URL` (optional, string): Path to the API used for external process that need to access the API, like ffmpeg.
Defaults to `[https|http]://localhost:{FILEBROKER_API_PORT}/` using https if a `FILEBROKER_CERT_PATH` is specified.

`FILEBROKER_CONCURRENT_VIDEO_TRANSCODE_LIMIT` (optional, non-zero usize): Maximum number of videos to be transcoded with ffmpeg concurrently.
Defaults to the number of CPUs / 2 or a maximum of 8.

`FILEBROKER_CONCURRENT_VIDEO_PREVIEW_LIMIT` (optional, non-zero usize): Limits concurrent video preview jobs per server instance.
The default is twice the number of available logical CPUs. HLS transcoding has a separate limit.

`FILEBROKER_TASK_POOL_WORKER_COUNT` (optional, non-zero usize): Number of worker threads in the pool for scheduled background tasks.
Defaults to 4.

`FILEBROKER_DISABLE_GENERATE_MISSING_HLS_STREAMS` (optional, boolean): Disable HLS transcoding for videos. Note that this
only disables the background task that generates the HLS streams for videos where it's missing and helps other servers,
videos uploaded to this server directly will still get transcoded.

`FILEBROKER_DISABLE_GENERATE_MISSING_THUMBNAILS` (optional, boolean): Disable task that generates missing thumbnails in
the background, thumbnails for objects uploaded to this server will still be created.

`FILEBROKER_DISABLE_GENERATE_MISSING_VIDEO_PREVIEWS` (optional, boolean): Disable the background task that generates
missing video previews. Previews for videos uploaded directly to this server will still be created.

`FILEBROKER_DISABLE_LOAD_MISSING_METADATA` (optional, boolean): Disable task that loads missing s3 object metadata.

`FILEBROKER_CAPTCHA_SITE_KEY` (optional, string): The site key for hCaptcha.

`FILEBROKER_CAPTCHA_SECRET` (optional, string): The secret for hCaptcha. If empty then captchas are disabled.

`FILEBROKER_HOST_BASE_PATH` (optional, string): Base path for the host, used to build links for email confirmation links etc. Uses the Host header of the request if absent.

`FILEBROKER_MAIL_SENDER_NAME` (optional, string): The name for the mail sender address, defaults to "filebroker".

`FILEBROKER_MAIL_SENDER_ADDRESS` (optional, string): Email address to send emails from, required to send mails.

`FILEBROKER_SMTP_HOST` (optional, string): The host name for the SMTP service to send mails through, required to send mails.

`FILEBROKER_SMTP_USER` (optional, string): The username to authenticate to the SMTP host with, required to send mails.

`FILEBROKER_SMTP_PASSWORD` (optional, string): The password to authenticate to the SMTP host with, required to send mails.

`FILEBROKER_MAILS_PER_HOUR_LIMIT` (optional, non-zero u32): The rate limit for maximum number of mails sent per hour, defaults to 120.

`FILEBROKER_DKIM_KEY_PATH` (optional, string): Path to the DKIM private key to sign emails with. Only necessary if you manage DKIM yourself,
if you send your mails through an SMTP relay that manages DKIM for you this is redundant.

`FILEBROKER_DKIM_SELECTOR` (optional, string): the DKIM selector for the DNS entry, used in combination with `FILEBROKER_DKIM_KEY_PATH`.

`FILEBROKER_DKIM_DOMAIN` (optional, string): The domain name verified through the DKIM entry, used in combination with `FILEBROKER_DKIM_KEY_PATH` and `FILEBROKER_DKIM_SELECTOR`.

`FILEBROKER_PG_ENABLE_SSL` (optional, boolean): Whether to enable SSL for postgres connection, defaults to false.

`FILEBROKER_PG_SSL_CERT_PATH` (optional, string): Path to the SSL certificate used for postgres connections, used in addition to the native certificate store. Meaningless if `FILEBROKER_PG_ENABLE_SSL` is not enabled.

`FILEBROKER_PRESIGNED_GET_EXPIRATION_SECS` (optional, u32): Number of seconds after which S3 presigned get URLs expire. May be set to 0 to disable presigned get URLs entirely, forcing clients to always use filebroker's /get-object endpoint. Defaults to 28800 (8 hours).

`FILEBROKER_RECONCILE_QUOTA_GRACE_PERIOD` (optional, string): The grace period for quota reconciliation, in ISO 8601 period format. Defaults to 30 days (P30D). When the available upload quota changes for a user, this time period determines how long the task will wait before deleting uploads that exceed the new quota.

`FILEBROKER_HTTP_SHUTDOWN_TIMEOUT_SECONDS` (optional, u64): The number of seconds to wait for HTTP server to shutdown gracefully before forcefully shutting down. Defaults to 1800 seconds (30 minutes).

`FILEBROKER_ENABLE_TAG_CACHE` (optional, boolean): Enables managing a cache to reflect the entire global tag hierarchy.
This enables the query compiler to embed the effective tag pks in the SQL query by resolving descendant and alias tags from the cache.
This enables the Postgres query planner to choose better query plans by being aware of the specific tag PKs at planning time.
Enabled by default.

Note that CORS headers are only set when running debug binaries for development, for production you need to set up nginx.
