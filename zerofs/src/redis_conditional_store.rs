//! Conditional-put coordination for S3-compatible stores that lack native
//! `If-Match` / `If-None-Match` support.
//!
//! This is a decorator [`ObjectStore`] that adds atomic create/update semantics
//! on top of any inner store by serialising the HEAD + PUT sequence behind a
//! distributed lock. It replaces the `S3ConditionalPut::Commit` variant that
//! previously lived in our `object_store` fork — by living one layer up, over
//! the public [`ObjectStore`] trait, it keeps Redis entirely out of the fork.
//!
//! Build the inner S3 store with `S3ConditionalPut::Disabled` (so it never
//! emits precondition headers) and wrap it with [`RedisConditionalStore`].
//!
//! Correctness relies on *every* writer to the affected keys going through the
//! same lock — the lock is the sole source of mutual exclusion.
//!
//! The lock alone does not cover a PUT whose outcome is unknown: it carries no
//! precondition, so it may still land after the lock is gone and overwrite the
//! next writer. A create therefore first saves the object as a *draft* next to
//! the lock. Whoever locks the path next completes the draft before anything
//! else, so every PUT that can still arrive carries the bytes already there.

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, CopyOptions, Error, GetOptions, GetResult, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use std::fmt::{self, Debug, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

const STORE: &str = "RedisConditionalStore";

// ---------------------------------------------------------------------------
// Lock abstraction
// ---------------------------------------------------------------------------

/// External coordination for conditional put operations.
///
/// Implementations provide mutual exclusion for writes to a given path, so a
/// HEAD + PUT sequence on a store without native conditional support is atomic.
#[async_trait]
pub trait PutCommit: Send + Sync + Debug {
    /// Acquire an exclusive lock for `path`.
    ///
    /// Returns a [`CommitLock`] carrying a deadline by which the guarded
    /// operation must complete. The lock is released when the guard is dropped.
    async fn lock(&self, path: &Path) -> Result<CommitLock>;
}

/// A held lock and the draft slot it protects.
#[async_trait]
pub trait LockGuard: Send + Sync {
    /// The draft left for this path by a writer that did not finish.
    async fn load_draft(&mut self) -> Result<Option<Vec<u8>>>;
    /// Save the draft. Must fail, leaving no draft, if the lock is no longer held.
    async fn save_draft(&mut self, draft: Vec<u8>) -> Result<()>;
    /// Remove the draft, whoever saved it. Does nothing if the lock is no longer held.
    async fn clear_draft(&mut self) -> Result<()>;
    /// Release the lock now. Must not block.
    fn release(self: Box<Self>);
    /// Keep the lock for `delay`, then let it expire on its own. Must not block.
    fn release_after(self: Box<Self>, delay: Duration);
}

/// An acquired lock with a deadline.
///
/// The caller must finish the guarded operation before [`Self::deadline`]; past
/// it the lock may have expired and another writer could proceed, so the caller
/// must abort. Released on drop, or [`UNRESOLVED_WRITE_HOLD`] later if a write
/// without a draft was started and its outcome never became known.
pub struct CommitLock {
    /// The instant by which the guarded operation must complete.
    pub deadline: tokio::time::Instant,
    write_unresolved: bool,
    guard: Option<Box<dyn LockGuard>>,
}

impl Debug for CommitLock {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommitLock")
            .field("deadline", &self.deadline)
            .field("write_unresolved", &self.write_unresolved)
            .finish_non_exhaustive()
    }
}

impl CommitLock {
    /// Create a `CommitLock` with the given deadline and release guard.
    pub fn new(deadline: tokio::time::Instant, guard: Box<dyn LockGuard>) -> Self {
        Self {
            deadline,
            write_unresolved: false,
            guard: Some(guard),
        }
    }

    fn guard(&mut self) -> &mut dyn LockGuard {
        self.guard.as_deref_mut().expect("taken only on drop")
    }
}

impl Drop for CommitLock {
    fn drop(&mut self) {
        let Some(guard) = self.guard.take() else {
            return;
        };
        if self.write_unresolved {
            guard.release_after(UNRESOLVED_WRITE_HOLD);
        } else {
            guard.release();
        }
    }
}

/// Wraps an [`ObjectStore`] and provides conditional-put semantics via an
/// external [`PutCommit`] lock.
///
/// `PutMode::Overwrite` writes pass straight through. `Create` and
/// `Update(version)` acquire a lock, complete a draft left by an earlier writer,
/// perform a HEAD to check the precondition, then issue an unconditional
/// overwrite PUT — all bounded by the lock deadline.
#[derive(Debug)]
pub struct RedisConditionalStore {
    inner: Arc<dyn ObjectStore>,
    commit: Arc<dyn PutCommit>,
}

impl RedisConditionalStore {
    /// Wrap `inner`, coordinating conditional writes through `commit`.
    pub fn new(inner: Arc<dyn ObjectStore>, commit: Arc<dyn PutCommit>) -> Self {
        Self { inner, commit }
    }

    /// Lock `location`, complete a pending draft, run `check`, then PUT
    /// unconditionally, all before the lock's deadline. An overrun is an error
    /// rather than a race with a writer that acquired the expired lock.
    ///
    /// Creates leave a draft until the PUT is confirmed. Updates cannot: a late
    /// copy of one would undo a later update of the same object. After an
    /// unresolved update, or a create that cannot be drafted, the path stays
    /// locked for [`UNRESOLVED_WRITE_HOLD`] instead, which makes a late arrival
    /// unlikely but not impossible.
    async fn put_if<F>(
        &self,
        location: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
        check: F,
    ) -> Result<PutResult>
    where
        F: std::future::Future<Output = Result<()>> + Send,
    {
        let draft = matches!(opts.mode, PutMode::Create)
            .then(|| Draft::encode(&payload, &opts))
            .flatten();
        opts.mode = PutMode::Overwrite;

        let mut lock = self.commit.lock(location).await?;
        let deadline = lock.deadline;
        let guarded = async {
            if let Some(pending) = lock.guard().load_draft().await? {
                let (payload, opts) = Draft::decode(&pending)?;
                tracing::info!("completing an unfinished conditional put of {location}");
                self.inner.put_opts(location, payload, opts).await?;
                lock.guard().clear_draft().await?;
            }
            check.await?;

            let Some(draft) = draft else {
                lock.write_unresolved = true;
                let result = self.inner.put_opts(location, payload, opts).await;
                lock.write_unresolved = matches!(&result, Err(e) if !is_conclusive(e));
                return result;
            };
            lock.guard().save_draft(draft).await?;
            let result = self.inner.put_opts(location, payload, opts).await?;
            // The object is in place, so a draft that stays behind only repeats it.
            if let Err(error) = lock.guard().clear_draft().await {
                tracing::warn!("failed to clear the draft of {location}: {error}");
            }
            Ok(result)
        };
        match tokio::time::timeout_at(deadline, guarded).await {
            Ok(result) => result,
            Err(_) => Err(Error::Generic {
                store: STORE,
                source: "conditional put timed out — lock may have expired".into(),
            }),
        }
    }
}

/// Everything needed to repeat a PUT: the body and the attributes, which carry
/// the ID by which SlateDB recognises its own write.
#[derive(serde::Serialize, serde::Deserialize)]
struct Draft {
    attributes: Vec<(DraftAttribute, String)>,
    body: Vec<u8>,
}

#[derive(serde::Serialize, serde::Deserialize)]
enum DraftAttribute {
    ContentDisposition,
    ContentEncoding,
    ContentLanguage,
    ContentType,
    CacheControl,
    StorageClass,
    Metadata(String),
}

impl Draft {
    /// Returns `None` for a write that is too large or that a draft cannot
    /// represent.
    fn encode(payload: &PutPayload, opts: &PutOptions) -> Option<Vec<u8>> {
        if payload.content_length() > MAX_DRAFT_BYTES || !opts.tags.encoded().is_empty() {
            return None;
        }
        let attributes = opts
            .attributes
            .iter()
            .map(|(attribute, value)| {
                let attribute = match attribute {
                    Attribute::ContentDisposition => DraftAttribute::ContentDisposition,
                    Attribute::ContentEncoding => DraftAttribute::ContentEncoding,
                    Attribute::ContentLanguage => DraftAttribute::ContentLanguage,
                    Attribute::ContentType => DraftAttribute::ContentType,
                    Attribute::CacheControl => DraftAttribute::CacheControl,
                    Attribute::StorageClass => DraftAttribute::StorageClass,
                    Attribute::Metadata(key) => DraftAttribute::Metadata(key.to_string()),
                    _ => return None,
                };
                Some((attribute, value.to_string()))
            })
            .collect::<Option<Vec<_>>>()?;
        let body = payload.iter().flatten().copied().collect();
        bincode::serialize(&Self { attributes, body }).ok()
    }

    fn decode(bytes: &[u8]) -> Result<(PutPayload, PutOptions)> {
        let draft: Self = bincode::deserialize(bytes).map_err(|e| Error::Generic {
            store: STORE,
            source: format!("unreadable draft: {e}").into(),
        })?;
        let attributes = draft
            .attributes
            .into_iter()
            .map(|(attribute, value)| {
                let attribute = match attribute {
                    DraftAttribute::ContentDisposition => Attribute::ContentDisposition,
                    DraftAttribute::ContentEncoding => Attribute::ContentEncoding,
                    DraftAttribute::ContentLanguage => Attribute::ContentLanguage,
                    DraftAttribute::ContentType => Attribute::ContentType,
                    DraftAttribute::CacheControl => Attribute::CacheControl,
                    DraftAttribute::StorageClass => Attribute::StorageClass,
                    DraftAttribute::Metadata(key) => Attribute::Metadata(key.into()),
                };
                (attribute, AttributeValue::from(value))
            })
            .collect();
        let opts = PutOptions {
            attributes,
            ..PutOptions::from(PutMode::Overwrite)
        };
        Ok((draft.body.into(), opts))
    }
}

/// Whether a failed PUT is known not to have been applied, now or later.
fn is_conclusive(error: &Error) -> bool {
    matches!(
        error,
        Error::NotFound { .. }
            | Error::NotSupported { .. }
            | Error::NotImplemented { .. }
            | Error::AlreadyExists { .. }
            | Error::Precondition { .. }
            | Error::PermissionDenied { .. }
            | Error::Unauthenticated { .. }
            | Error::InvalidPath { .. }
            | Error::UnknownConfigurationKey { .. }
    )
}

impl Display for RedisConditionalStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "RedisConditionalStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for RedisConditionalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        match opts.mode.clone() {
            // Unconditional write: nothing to coordinate.
            PutMode::Overwrite => self.inner.put_opts(location, payload, opts).await,

            // Create: must not already exist.
            PutMode::Create => {
                let check = async {
                    match self.inner.head(location).await {
                        Ok(_) => Err(Error::AlreadyExists {
                            path: location.to_string(),
                            source: "object already exists (checked under lock)".into(),
                        }),
                        Err(Error::NotFound { .. }) => Ok(()),
                        Err(e) => Err(e),
                    }
                };
                self.put_if(location, payload, opts, check).await
            }

            // Update: current object must exist with the expected ETag.
            PutMode::Update(version) => {
                let check = async {
                    let meta = match self.inner.head(location).await {
                        Ok(meta) => meta,
                        Err(Error::NotFound { path, .. }) => {
                            return Err(Error::Precondition {
                                path,
                                source: "object does not exist (checked under lock)".into(),
                            });
                        }
                        Err(e) => return Err(e),
                    };
                    if meta.e_tag != version.e_tag {
                        return Err(Error::Precondition {
                            path: location.to_string(),
                            source: format!(
                                "ETag mismatch: expected {:?}, found {:?}",
                                version.e_tag, meta.e_tag
                            )
                            .into(),
                        });
                    }
                    Ok(())
                };
                self.put_if(location, payload, opts, check).await
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// Lua script for atomic check-and-delete: only deletes the key when its value
/// matches the caller's token, so a client can never release another's lock.
const UNLOCK_SCRIPT: &str = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end";

/// Lua script for atomic check-and-expire: shortens or extends the TTL only
/// while the caller still owns the lock.
const EXPIRE_SCRIPT: &str = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end";

/// Lua script that saves a draft only while the caller still owns the lock, so
/// a writer that stalled past the TTL cannot claim a path that has moved on.
const SAVE_DRAFT_SCRIPT: &str = "if redis.call('get', KEYS[1]) == ARGV[1] then redis.call('set', KEYS[2], ARGV[2], 'PX', ARGV[3]) return 1 else return 0 end";

/// Lua script that removes a draft only while the caller still owns the lock.
const CLEAR_DRAFT_SCRIPT: &str = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[2]) else return 0 end";

/// Largest object that is saved as a draft.
const MAX_DRAFT_BYTES: usize = 16 * 1024 * 1024;

/// How long an abandoned draft is kept. Only bounds what Redis accumulates; no
/// PUT arrives this late.
const DRAFT_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// How long a path stays locked after a PUT without a draft whose outcome is
/// unknown.
const UNRESOLVED_WRITE_HOLD: Duration = Duration::from_secs(120);

/// How long to wait for Redis. The client's default of 500 ms is too short for
/// `appendfsync always` on a busy disk.
const REDIS_TIMEOUT: Duration = Duration::from_secs(10);

/// Default lock TTL (safety net for crash recovery).
const DEFAULT_LOCK_TTL: Duration = Duration::from_secs(300);

/// Margin subtracted from the TTL to produce the operation deadline, covering
/// network round-trip, scheduling delays, and clock skew.
const DEADLINE_SAFETY_MARGIN: Duration = Duration::from_secs(10);

/// Default timeout for acquiring a lock before erroring out. Outlasts the TTL,
/// so a restart waits for the lock of a crashed process instead of failing.
const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(330);

/// Interval between acquire retries while the lock is held by another client.
const RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// A [`PutCommit`] backed by [Redis](https://redis.io/).
///
/// Locks via `SET key token NX PX ttl` and releases with a token-checked Lua
/// script, so only the holder can unlock. The TTL auto-expires the lock if the
/// holder crashes. Operations must complete within the TTL or they are aborted.
#[derive(Debug)]
pub struct RedisCommit {
    client: redis::Client,
    key_prefix: String,
    lock_ttl: Duration,
    acquire_timeout: Duration,
}

impl RedisCommit {
    /// Connect to the given Redis URL (`redis://[user:pass@]host:port[/db]` or
    /// `rediss://...` for TLS). No connection is opened until [`lock`] is called.
    ///
    /// [`lock`]: PutCommit::lock
    pub fn new(url: impl redis::IntoConnectionInfo) -> Result<Self> {
        let client = redis::Client::open(url).map_err(|e| Error::Generic {
            store: STORE,
            source: format!("failed to create Redis client: {e}").into(),
        })?;
        Ok(Self {
            client,
            key_prefix: "s3-lock".into(),
            lock_ttl: DEFAULT_LOCK_TTL,
            acquire_timeout: DEFAULT_ACQUIRE_TIMEOUT,
        })
    }
}

#[async_trait]
impl PutCommit for RedisCommit {
    async fn lock(&self, path: &Path) -> Result<CommitLock> {
        let path_hex = hex_encode(path.as_ref().as_bytes());
        let key = format!("{}:{path_hex}", self.key_prefix);
        let draft_key = format!("{}-draft:{path_hex}", self.key_prefix);
        let token = generate_token();

        let conn = self
            .client
            .get_multiplexed_async_connection_with_config(
                &redis::AsyncConnectionConfig::new()
                    .set_connection_timeout(Some(REDIS_TIMEOUT))
                    .set_response_timeout(Some(REDIS_TIMEOUT)),
            )
            .await
            .map_err(|e| Error::Generic {
                store: STORE,
                source: format!("failed to connect to Redis: {e}").into(),
            })?;

        let mut guard = Box::new(RedisLockGuard {
            conn,
            key,
            draft_key,
            token,
        });
        let ttl_ms = self.lock_ttl.as_millis() as u64;
        let acquire_deadline = tokio::time::Instant::now() + self.acquire_timeout;

        loop {
            // The TTL runs from some point after this.
            let requested_at = tokio::time::Instant::now();
            let result: redis::RedisResult<redis::Value> = redis::cmd("SET")
                .arg(&guard.key)
                .arg(&guard.token)
                .arg("NX")
                .arg("PX")
                .arg(ttl_ms)
                .query_async(&mut guard.conn)
                .await;
            match result {
                Ok(redis::Value::Okay) => {
                    let deadline =
                        requested_at + self.lock_ttl.saturating_sub(DEADLINE_SAFETY_MARGIN);
                    return Ok(CommitLock::new(deadline, guard));
                }
                Ok(_) => {}
                Err(e) => {
                    // The lock may be ours with only the reply lost.
                    guard.release();
                    return Err(Error::Generic {
                        store: STORE,
                        source: format!("Redis SET error: {e}").into(),
                    });
                }
            }

            if tokio::time::Instant::now() >= acquire_deadline {
                return Err(Error::Generic {
                    store: STORE,
                    source: format!("timeout acquiring lock for {path}").into(),
                });
            }

            tokio::time::sleep(RETRY_INTERVAL).await;
        }
    }
}

/// Gives up a Redis lock with a fire-and-forget script. The TTL is the safety
/// net if the spawn cannot run (e.g. during runtime shutdown).
struct RedisLockGuard {
    conn: redis::aio::MultiplexedConnection,
    key: String,
    draft_key: String,
    token: String,
}

fn draft_error(op: &str, error: impl Display) -> Error {
    Error::Generic {
        store: STORE,
        source: format!("failed to {op} draft: {error}").into(),
    }
}

#[async_trait]
impl LockGuard for RedisLockGuard {
    async fn load_draft(&mut self) -> Result<Option<Vec<u8>>> {
        redis::cmd("GET")
            .arg(&self.draft_key)
            .query_async(&mut self.conn)
            .await
            .map_err(|e| draft_error("load", e))
    }

    async fn save_draft(&mut self, draft: Vec<u8>) -> Result<()> {
        let saved: i32 = redis::Script::new(SAVE_DRAFT_SCRIPT)
            .key(&self.key)
            .key(&self.draft_key)
            .arg(&self.token)
            .arg(draft)
            .arg(DRAFT_TTL.as_millis() as u64)
            .invoke_async(&mut self.conn)
            .await
            .map_err(|e| draft_error("save", e))?;
        if saved == 0 {
            return Err(draft_error("save", "the lock has expired"));
        }
        Ok(())
    }

    async fn clear_draft(&mut self) -> Result<()> {
        redis::Script::new(CLEAR_DRAFT_SCRIPT)
            .key(&self.key)
            .key(&self.draft_key)
            .arg(&self.token)
            .invoke_async::<i32>(&mut self.conn)
            .await
            .map_err(|e| draft_error("clear", e))?;
        Ok(())
    }

    fn release(mut self: Box<Self>) {
        tokio::spawn(async move {
            let _: std::result::Result<i32, _> = redis::Script::new(UNLOCK_SCRIPT)
                .key(&self.key)
                .arg(&self.token)
                .invoke_async(&mut self.conn)
                .await;
        });
    }

    fn release_after(mut self: Box<Self>, delay: Duration) {
        tokio::spawn(async move {
            let _: std::result::Result<i32, _> = redis::Script::new(EXPIRE_SCRIPT)
                .key(&self.key)
                .arg(&self.token)
                .arg(delay.as_millis() as u64)
                .invoke_async(&mut self.conn)
                .await;
        });
    }
}

/// Generate a random 32-character hex token for lock ownership.
fn generate_token() -> String {
    let bytes: [u8; 16] = rand::random();
    hex_encode(&bytes)
}

/// Lowercase hex-encode a byte slice.
fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(char::from_digit((b >> 4) as u32, 16).unwrap());
        s.push(char::from_digit((b & 0xf) as u32, 16).unwrap());
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Mutex;
    use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

    /// In-process stand-in for Redis: one lock and one draft for every path.
    #[derive(Debug, Default)]
    struct LocalCommit(Arc<AsyncMutex<Option<Vec<u8>>>>);

    struct LocalGuard(OwnedMutexGuard<Option<Vec<u8>>>);

    #[async_trait]
    impl LockGuard for LocalGuard {
        async fn load_draft(&mut self) -> Result<Option<Vec<u8>>> {
            Ok(self.0.clone())
        }

        async fn save_draft(&mut self, draft: Vec<u8>) -> Result<()> {
            *self.0 = Some(draft);
            Ok(())
        }

        async fn clear_draft(&mut self) -> Result<()> {
            *self.0 = None;
            Ok(())
        }

        fn release(self: Box<Self>) {}

        fn release_after(self: Box<Self>, delay: Duration) {
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                drop(self);
            });
        }
    }

    #[async_trait]
    impl PutCommit for LocalCommit {
        async fn lock(&self, _path: &Path) -> Result<CommitLock> {
            let guard = Arc::clone(&self.0).lock_owned().await;
            let deadline = tokio::time::Instant::now() + DEFAULT_LOCK_TTL;
            Ok(CommitLock::new(deadline, Box::new(LocalGuard(guard))))
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum FirstPut {
        /// The connection breaks, yet the request reaches the backend later.
        LandsLate,
        /// The connection breaks and the request is lost.
        Lost,
        /// The backend never answers.
        Hangs,
        /// The backend refuses the request.
        Denied,
    }

    #[derive(Debug)]
    struct FlakyStore {
        inner: Arc<InMemory>,
        first_put: Arc<Mutex<Option<FirstPut>>>,
    }

    impl Display for FlakyStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.write_str("FlakyStore")
        }
    }

    #[async_trait]
    impl ObjectStore for FlakyStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Result<PutResult> {
            let first_put = self.first_put.lock().unwrap().take();
            match first_put {
                None => self.inner.put_opts(location, payload, opts).await,
                Some(FirstPut::LandsLate) => {
                    let (inner, location) = (Arc::clone(&self.inner), location.clone());
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        inner.put_opts(&location, payload, opts).await.unwrap();
                    });
                    Err(Error::Generic {
                        store: "FlakyStore",
                        source: "connection reset".into(),
                    })
                }
                Some(FirstPut::Lost) => Err(Error::Generic {
                    store: "FlakyStore",
                    source: "connection reset".into(),
                }),
                Some(FirstPut::Hangs) => std::future::pending().await,
                Some(FirstPut::Denied) => Err(Error::PermissionDenied {
                    path: location.to_string(),
                    source: "denied".into(),
                }),
            }
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct TestStore {
        store: RedisConditionalStore,
        first_put: Arc<Mutex<Option<FirstPut>>>,
    }

    impl std::ops::Deref for TestStore {
        type Target = RedisConditionalStore;

        fn deref(&self) -> &Self::Target {
            &self.store
        }
    }

    fn store(first_put: Option<FirstPut>) -> TestStore {
        let first_put = Arc::new(Mutex::new(first_put));
        let inner = FlakyStore {
            inner: Arc::new(InMemory::new()),
            first_put: Arc::clone(&first_put),
        };
        TestStore {
            store: RedisConditionalStore::new(Arc::new(inner), Arc::new(LocalCommit::default())),
            first_put,
        }
    }

    async fn create(store: &RedisConditionalStore, body: &'static str) -> Result<PutResult> {
        store
            .put_opts(&Path::from("manifest"), body.into(), PutMode::Create.into())
            .await
    }

    async fn read(store: &RedisConditionalStore) -> Bytes {
        let result = store.get(&Path::from("manifest")).await.unwrap();
        result.bytes().await.unwrap()
    }

    #[tokio::test]
    async fn only_one_of_concurrent_creates_and_updates_succeeds() {
        let store = store(None);
        let results = futures::future::join_all((0..8).map(|_| create(&store, "a"))).await;
        let mut winners: Vec<_> = results.into_iter().filter_map(Result::ok).collect();
        assert_eq!(winners.len(), 1);

        let mode = PutMode::Update(winners.remove(0).into());
        let path = Path::from("manifest");
        let results = futures::future::join_all(
            (0..8).map(|_| store.put_opts(&path, "b".into(), mode.clone().into())),
        )
        .await;
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    }

    /// The next writer completes the unfinished create at once and loses to it.
    /// A copy that arrives later changes nothing.
    async fn assert_next_writer_completes(first_put: FirstPut) {
        let store = store(Some(first_put));
        let path = Path::from("manifest");
        let id = Attribute::Metadata("put-id".into());
        let mut opts = PutOptions::from(PutMode::Create);
        opts.attributes.insert(id.clone(), "1".into());
        let first = store.put_opts(&path, "first".into(), opts);
        assert!(!matches!(
            tokio::time::timeout(Duration::from_secs(1), first).await,
            Ok(Ok(_))
        ));

        let start = tokio::time::Instant::now();
        let second = create(&store, "second").await;
        assert!(matches!(second, Err(Error::AlreadyExists { .. })));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "nothing to wait for"
        );

        for _ in 0..2 {
            assert_eq!(read(&store).await, "first");
            let attributes = store.get(&path).await.unwrap().attributes;
            assert_eq!(attributes.get(&id).map(|v| v.as_ref()), Some("1"));
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        let mut lock = store.commit.lock(&path).await.unwrap();
        assert!(lock.guard().load_draft().await.unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn late_create_is_completed_by_the_next_writer() {
        assert_next_writer_completes(FirstPut::LandsLate).await;
    }

    #[tokio::test(start_paused = true)]
    async fn lost_create_is_completed_by_the_next_writer() {
        assert_next_writer_completes(FirstPut::Lost).await;
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_create_is_completed_by_the_next_writer() {
        assert_next_writer_completes(FirstPut::Hangs).await;
    }

    async fn seconds_locked_after_update(first_put: FirstPut) -> u64 {
        let store = store(None);
        let version = create(&store, "a").await.unwrap();
        let path = Path::from("manifest");
        let update = |body: &'static str| {
            store.put_opts(
                &path,
                body.into(),
                PutMode::Update(version.clone().into()).into(),
            )
        };
        *store.first_put.lock().unwrap() = Some(first_put);
        update("b").await.unwrap_err();

        let start = tokio::time::Instant::now();
        update("c").await.unwrap();
        start.elapsed().as_secs()
    }

    #[tokio::test(start_paused = true)]
    async fn unresolved_update_keeps_the_lock_for_a_while() {
        let locked = seconds_locked_after_update(FirstPut::Lost).await;
        assert_eq!(locked, UNRESOLVED_WRITE_HOLD.as_secs());
    }

    #[tokio::test(start_paused = true)]
    async fn refused_update_releases_the_lock_at_once() {
        assert_eq!(seconds_locked_after_update(FirstPut::Denied).await, 0);
    }

    #[test]
    fn oversized_write_is_not_drafted() {
        let opts = PutOptions::from(PutMode::Create);
        let body = |len| PutPayload::from(vec![0u8; len]);
        assert!(Draft::encode(&body(MAX_DRAFT_BYTES), &opts).is_some());
        assert!(Draft::encode(&body(MAX_DRAFT_BYTES + 1), &opts).is_none());
    }

    /// `ZEROFS_TEST_REDIS_URL=redis://127.0.0.1:6379 cargo test --lib redis -- --ignored`
    #[tokio::test]
    #[ignore = "needs a Redis server"]
    async fn redis_keeps_drafts_and_fences_expired_owners() {
        let url = std::env::var("ZEROFS_TEST_REDIS_URL").expect("ZEROFS_TEST_REDIS_URL");
        let mut commit = RedisCommit::new(url).unwrap();
        commit.key_prefix = format!("zerofs-test-{}", generate_token());
        let path = Path::from("manifest");

        let mut first = commit.lock(&path).await.unwrap();
        assert_eq!(first.guard().load_draft().await.unwrap(), None);
        first.guard().save_draft(b"a\0b".to_vec()).await.unwrap();
        drop(first);

        commit.lock_ttl = Duration::from_millis(200);
        let mut stalled = commit.lock(&path).await.unwrap();
        assert_eq!(
            stalled.guard().load_draft().await.unwrap().as_deref(),
            Some(&b"a\0b"[..])
        );
        // Not released: the next owner gets in only through the expired TTL.
        let mut next = commit.lock(&path).await.unwrap();
        stalled
            .guard()
            .save_draft(b"stale".to_vec())
            .await
            .unwrap_err();
        stalled.guard().clear_draft().await.unwrap();
        assert!(next.guard().load_draft().await.unwrap().is_some());
        next.guard().clear_draft().await.unwrap();
        assert_eq!(next.guard().load_draft().await.unwrap(), None);
    }

    #[test]
    fn hex_encode_roundtrip() {
        assert_eq!(hex_encode(b"foo/bar"), "666f6f2f626172");
        assert_eq!(hex_encode(b""), "");
    }

    #[test]
    fn tokens_are_unique_32_hex() {
        let (a, b) = (generate_token(), generate_token());
        assert_eq!(a.len(), 32);
        assert_eq!(b.len(), 32);
        assert_ne!(a, b);
    }

    #[test]
    fn invalid_url_errors() {
        assert!(RedisCommit::new("not-a-valid-url").is_err());
    }
}
