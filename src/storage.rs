//! The fund's S3 buckets: the shared market-data archive and each profile's own bucket. A Standard-class object is
//! written under its `Key`, checked by S3 against a SHA-256 on upload and read back byte for byte before the write
//! counts as done; an object in a class billed or delayed on read is refused here, and Deep Archive goes through `raw`.
//! Rows billed per gigabyte read are read only through `ticks`, which `checks/metered-reads` holds to its readers.

pub mod journal;
pub mod logs;
pub mod parquet;
pub mod provenance;
pub mod quote_bars;
pub mod raw;
pub mod reference;
pub mod scratch;
pub mod ticks;
pub mod trade_bars;

use std::collections::HashMap;
use std::ops::Range;

use aws_sdk_s3::primitives::{ByteStream, ByteStreamError};
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumMode};
use bytes::Bytes;

use crate::common::storage::{EntityTag, ObjectKey, SeriesPrefix, StorageClass, TicksKey};
use crate::ingest::VariableRefusal;
use provenance::Provenance;

/// One S3 bucket the fund writes: the shared market data or a profile's own.
#[derive(Clone)]
pub struct Bucket {
    s3_client: aws_sdk_s3::Client,
    bucket_name: String,
}

/// Why a write or read did not complete.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BucketError {
    #[error("writing {path} failed: {reason}")]
    Put { path: String, reason: String },
    #[error("reading {path} failed: {reason}")]
    Get { path: String, reason: String },
    #[error("listing {series} failed: {reason}")]
    List {
        series: SeriesPrefix,
        reason: String,
    },
    #[error("deleting {path} failed: {reason}")]
    Delete { path: String, reason: String },
    /// A create found the key already written, or a replace found it changed since it was read.
    #[error("{path} was written by someone else first; read it again")]
    Contended { path: String },
    /// The key's storage class is delayed or billed on read, so this path does not verify it by reading it back.
    #[error("{path} lands in a class this path does not read back")]
    Unverifiable { path: String },
    #[error("{path} read back {read} bytes where {written} were written")]
    ReadBackMismatch {
        path: String,
        written: usize,
        read: usize,
    },
    #[error("{path} was absent when read back after {written} bytes were written")]
    VanishedAfterWrite { path: String, written: usize },
    /// The key's class bills every byte read, so only the reader that class allows may read it.
    #[error("{path} is billed per byte read and is read only through its own reader")]
    BilledOnRead { path: String },
}

/// Why a file of any layout was not encoded, kept as the layout's own refusal.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EncodeRefusal {
    /// Quote and trade bars share one refusal, so the layout is named by the key the caller holds.
    #[error("bars not encoded: {0:?}")]
    Bars(parquet::EncodeRefusal),
    #[error("reference table not encoded: {0:?}")]
    Reference(reference::ReferenceRefusal),
    #[error("journal not encoded: {0:?}")]
    Journal(journal::EncodeRefusal),
    #[error("logs not encoded: {0:?}")]
    Logs(logs::EncodeRefusal),
}

/// Why a file of any layout was not decoded, kept as the layout's own refusal.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum DecodeRefusal {
    /// Quote and trade bars share one refusal, so the layout is named by the key the caller holds.
    #[error("bars not decoded: {0}")]
    Bars(parquet::DecodeRefusal),
    #[error("reference table not decoded: {0:?}")]
    Reference(reference::ReferenceRefusal),
    #[error("journal not decoded: {0:?}")]
    Journal(journal::DecodeRefusal),
}

/// Wraps each layout's refusal into the one enum that keeps it, so `?` reaches it through `From`.
macro_rules! wrap_refusal {
    ($($outer:ident :: $variant:ident ($inner:ty)),* $(,)?) => {$(
        impl From<$inner> for $outer {
            fn from(refusal: $inner) -> Self {
                Self::$variant(refusal)
            }
        }
    )*};
}

wrap_refusal!(
    EncodeRefusal::Bars(parquet::EncodeRefusal),
    EncodeRefusal::Reference(reference::ReferenceRefusal),
    EncodeRefusal::Journal(journal::EncodeRefusal),
    EncodeRefusal::Logs(logs::EncodeRefusal),
    DecodeRefusal::Bars(parquet::DecodeRefusal),
    DecodeRefusal::Reference(reference::ReferenceRefusal),
    DecodeRefusal::Journal(journal::DecodeRefusal),
);

impl Bucket {
    /// The shared market-data archive named by `AWS_S3_ARCHIVE_BUCKET_NAME`, which only the archiver writes.
    pub fn archive(configuration: &aws_config::SdkConfig) -> Result<Self, VariableRefusal> {
        Self::named(configuration, "AWS_S3_ARCHIVE_BUCKET_NAME")
    }

    /// This profile's journals, logs, configuration and scratch, named by `AWS_S3_PROFILE_BUCKET_NAME`.
    pub fn profile(configuration: &aws_config::SdkConfig) -> Result<Self, VariableRefusal> {
        Self::named(configuration, "AWS_S3_PROFILE_BUCKET_NAME")
    }

    /// A bucket an operator names outright, such as the source of a one-time copy.
    pub fn named_by(configuration: &aws_config::SdkConfig, bucket_name: String) -> Self {
        Self {
            s3_client: aws_sdk_s3::Client::new(configuration),
            bucket_name,
        }
    }

    fn named(
        configuration: &aws_config::SdkConfig,
        variable: &'static str,
    ) -> Result<Self, VariableRefusal> {
        Ok(Self {
            s3_client: aws_sdk_s3::Client::new(configuration),
            bucket_name: crate::ingest::variable(variable)?,
        })
    }

    /// Writes `body` under `key` and returns once the same bytes have been read back.
    pub async fn put(&self, key: &impl ObjectKey, body: Vec<u8>) -> Result<(), BucketError> {
        self.write(key, body, Condition::Any, None).await
    }

    /// Writes `body` under `key` as `put` does, with `provenance` in the object's metadata, which a HEAD reads back.
    pub async fn publish(
        &self,
        key: &impl ObjectKey,
        body: Vec<u8>,
        provenance: &Provenance,
    ) -> Result<(), BucketError> {
        self.write(
            key,
            body,
            Condition::Any,
            Some(provenance.object_metadata()),
        )
        .await
    }

    /// Writes `body` only if nothing is under `key` yet, so two writers can never both take it.
    pub async fn create(&self, key: &impl ObjectKey, body: Vec<u8>) -> Result<(), BucketError> {
        self.write(key, body, Condition::Absent, None).await
    }

    /// Writes `body` only if `key` still holds the version `tag` names.
    pub async fn replace(
        &self,
        key: &impl ObjectKey,
        body: Vec<u8>,
        tag: &EntityTag,
    ) -> Result<(), BucketError> {
        self.write(key, body, Condition::Unchanged(tag), None).await
    }

    /// Writes and verifies `body`, logging the outcome here so no caller has to.
    async fn write(
        &self,
        key: &impl ObjectKey,
        body: Vec<u8>,
        condition: Condition<'_>,
        metadata: Option<HashMap<String, String>>,
    ) -> Result<(), BucketError> {
        let bytes = body.len();
        let condition_name: &'static str = condition.into();
        let written = self.write_verified(key, body, condition, metadata).await;
        match &written {
            Ok(()) => {
                tracing::debug!(
                    path = key.path(),
                    bytes,
                    condition = condition_name,
                    "Wrote an object"
                )
            }
            Err(error) => {
                tracing::warn!(path = key.path(), bytes, condition = condition_name, %error, "Object not written")
            }
        }
        written
    }

    async fn write_verified(
        &self,
        key: &impl ObjectKey,
        body: Vec<u8>,
        condition: Condition<'_>,
        metadata: Option<HashMap<String, String>>,
    ) -> Result<(), BucketError> {
        let path = key.path();
        match key.storage_class() {
            StorageClass::Standard => {}
            StorageClass::GlacierInstantRetrieval | StorageClass::DeepArchive => {
                return Err(BucketError::Unverifiable { path });
            }
        }
        let request = self
            .s3_client
            .put_object()
            .bucket(&self.bucket_name)
            .key(&path)
            .checksum_algorithm(ChecksumAlgorithm::Sha256)
            .set_metadata(metadata)
            .body(ByteStream::from(body.clone()));
        let request = match condition {
            Condition::Any => request,
            Condition::Absent => request.if_none_match("*"),
            Condition::Unchanged(tag) => request.if_match(tag.as_str()),
        };
        request.send().await.map_err(|error| {
            // 412 is a precondition that failed; 409 is a conditional write that raced another.
            match error
                .raw_response()
                .map(|response| response.status().as_u16())
            {
                Some(409 | 412) => BucketError::Contended { path: path.clone() },
                Some(_) | None => BucketError::Put {
                    path: path.clone(),
                    reason: aws_sdk_s3::error::DisplayErrorContext(error).to_string(),
                },
            }
        })?;
        read_back(path, &body, self.get(key).await?)
    }

    /// Deletes the object under `key`; deleting one already gone succeeds, as S3 answers it.
    pub async fn delete(&self, key: &impl ObjectKey) -> Result<(), BucketError> {
        let path = key.path();
        match self
            .s3_client
            .delete_object()
            .bucket(&self.bucket_name)
            .key(&path)
            .send()
            .await
        {
            Ok(_) => {
                tracing::debug!(path, "Deleted an object");
                Ok(())
            }
            Err(error) => {
                let error = BucketError::Delete {
                    path: path.clone(),
                    reason: aws_sdk_s3::error::DisplayErrorContext(error).to_string(),
                };
                tracing::warn!(path, %error, "Object not deleted");
                Err(error)
            }
        }
    }

    /// Every path under `series`, across as many pages as S3 answers with.
    pub async fn list(&self, series: &SeriesPrefix) -> Result<Vec<String>, BucketError> {
        let mut pages = self
            .s3_client
            .list_objects_v2()
            .bucket(&self.bucket_name)
            .prefix(series.as_str())
            .into_paginator()
            .send();
        let mut paths = Vec::new();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|error| BucketError::List {
                series: series.clone(),
                reason: aws_sdk_s3::error::DisplayErrorContext(error).to_string(),
            })?;
            paths.extend(
                page.contents()
                    .iter()
                    .filter_map(|object| object.key().map(String::from)),
            );
        }
        Ok(paths)
    }

    /// The object under `key`, or `None` when nothing is there; S3 verifies the stored checksum as it streams.
    pub async fn get(&self, key: &impl ObjectKey) -> Result<Option<Vec<u8>>, BucketError> {
        Ok(self.get_tagged(key).await?.map(|(body, _)| body))
    }

    /// The tag of the version under `key` now, without reading it; `None` when the object is gone.
    pub async fn tag(&self, key: &impl ObjectKey) -> Result<Option<EntityTag>, BucketError> {
        Ok(self.extent(key).await?.map(|(_, tag)| tag))
    }

    /// The byte length and tag of the version under `key` now, without reading it; `None` when nothing is there.
    pub async fn extent(
        &self,
        key: &impl ObjectKey,
    ) -> Result<Option<(u64, EntityTag)>, BucketError> {
        let path = key.path();
        let Some(response) = self.head(&path).await? else {
            return Ok(None);
        };
        let failed = |reason: String| BucketError::Get {
            path: path.clone(),
            reason,
        };
        let length = response
            .content_length()
            .ok_or_else(|| failed("no content length".to_string()))?;
        let length =
            u64::try_from(length).map_err(|_| failed(format!("a content length of {length}")))?;
        let tag = response
            .e_tag()
            .ok_or_else(|| failed("no entity tag".to_string()))?;
        Ok(Some((length, EntityTag::new(tag))))
    }

    /// The bytes in `range` of the version under `key` tagged `tag`, refused unless that version is still there and
    /// the whole range is; an empty range reads and checks nothing, and no range is checksummed, since S3 checksums
    /// cover only a whole object.
    pub async fn get_range(
        &self,
        key: &impl ObjectKey,
        tag: &EntityTag,
        range: Range<u64>,
    ) -> Result<Bytes, BucketError> {
        unbilled(key)?;
        self.range(key.path(), tag, range).await
    }

    /// The bytes in `range` of the ticks under `key` tagged `tag`, as `get_range` reads them, each byte billed.
    pub(crate) async fn get_range_billed(
        &self,
        key: &TicksKey,
        tag: &EntityTag,
        range: Range<u64>,
    ) -> Result<Bytes, BucketError> {
        self.range(key.path(), tag, range).await
    }

    async fn range(
        &self,
        path: String,
        tag: &EntityTag,
        range: Range<u64>,
    ) -> Result<Bytes, BucketError> {
        let failed = |reason: String| BucketError::Get {
            path: path.clone(),
            reason,
        };
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let response = self
            .s3_client
            .get_object()
            .bucket(&self.bucket_name)
            .key(&path)
            .if_match(tag.as_str())
            .range(format!("bytes={}-{}", range.start, range.end - 1))
            .send()
            .await
            .map_err(|error| failed(aws_sdk_s3::error::DisplayErrorContext(error).to_string()))?;
        let body = response
            .body
            .collect()
            .await
            .map_err(|error| failed(error.to_string()))?
            .into_bytes();
        whole_range(path, body, range)
    }

    async fn head(
        &self,
        path: &str,
    ) -> Result<Option<aws_sdk_s3::operation::head_object::HeadObjectOutput>, BucketError> {
        match self
            .s3_client
            .head_object()
            .bucket(&self.bucket_name)
            .key(path)
            .send()
            .await
        {
            Ok(response) => Ok(Some(response)),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_not_found()) =>
            {
                Ok(None)
            }
            Err(error) => Err(BucketError::Get {
                path: path.to_string(),
                reason: aws_sdk_s3::error::DisplayErrorContext(error).to_string(),
            }),
        }
    }

    /// The object under `key` with the tag of the version read, which a `replace` must still match.
    pub async fn get_tagged(
        &self,
        key: &impl ObjectKey,
    ) -> Result<Option<(Vec<u8>, EntityTag)>, BucketError> {
        unbilled(key)?;
        let path = key.path();
        let failed = |reason: String| BucketError::Get {
            path: path.clone(),
            reason,
        };
        let Some(response) = self.object(&path).await? else {
            return Ok(None);
        };
        let tag = EntityTag::new(
            response
                .e_tag()
                .ok_or_else(|| failed("no entity tag".to_string()))?,
        );
        let body = response
            .body
            .collect()
            .await
            .map_err(|error| failed(error.to_string()))?;
        Ok(Some((body.into_bytes().to_vec(), tag)))
    }

    /// The object under `key` read as it streams, for one too large to hold; `None` when nothing is there.
    pub async fn stream(
        &self,
        key: &impl ObjectKey,
    ) -> Result<Option<impl tokio::io::AsyncBufRead + Unpin>, BucketError> {
        unbilled(key)?;
        Ok(self
            .object(&key.path())
            .await?
            .map(|response| response.body.into_async_read()))
    }

    async fn object(
        &self,
        path: &str,
    ) -> Result<Option<aws_sdk_s3::operation::get_object::GetObjectOutput>, BucketError> {
        match self
            .s3_client
            .get_object()
            .bucket(&self.bucket_name)
            .key(path)
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await
        {
            Ok(response) => Ok(Some(response)),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_no_such_key()) =>
            {
                Ok(None)
            }
            Err(error) => Err(BucketError::Get {
                path: path.to_string(),
                reason: aws_sdk_s3::error::DisplayErrorContext(error).to_string(),
            }),
        }
    }
}

/// Whether `error` came from transferring a `Bucket::stream` body rather than from the bytes it delivered; a failed
/// checksum counts as transfer, since a reread can clear it.
pub fn interrupted(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        error
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
            .is_some_and(|inner| inner.is::<ByteStreamError>())
    })
}

/// Refuses `key` when its class bills every byte read, so no general read can reach it by mistake.
fn unbilled(key: &impl ObjectKey) -> Result<(), BucketError> {
    match key.storage_class() {
        StorageClass::Standard | StorageClass::DeepArchive => Ok(()),
        StorageClass::GlacierInstantRetrieval => {
            Err(BucketError::BilledOnRead { path: key.path() })
        }
    }
}

/// Whether `read` is the `written` body, with an absent object told apart from a short one.
fn read_back(path: String, written: &[u8], read: Option<Vec<u8>>) -> Result<(), BucketError> {
    match read {
        Some(read) if read == written => Ok(()),
        Some(read) => Err(BucketError::ReadBackMismatch {
            path,
            written: written.len(),
            read: read.len(),
        }),
        None => Err(BucketError::VanishedAfterWrite {
            path,
            written: written.len(),
        }),
    }
}

/// `body` when it is exactly as long as `range`, refused otherwise.
fn whole_range(path: String, body: Bytes, range: Range<u64>) -> Result<Bytes, BucketError> {
    match body.len() as u64 == range.end - range.start {
        true => Ok(body),
        false => Err(BucketError::Get {
            reason: format!("{} bytes where {range:?} was asked for", body.len()),
            path,
        }),
    }
}

#[derive(Clone, Copy, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
enum Condition<'a> {
    Any,
    Absent,
    Unchanged(&'a EntityTag),
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;
    use crate::common::storage::{Key, Provider, TickKind, TickProvider, TicksKey};
    use crate::common::time::SessionDate;

    #[tokio::test]
    async fn test_a_deep_archive_key_is_refused_before_any_request() {
        let configuration = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .build();
        let archive = Bucket {
            s3_client: aws_sdk_s3::Client::from_conf(configuration),
            bucket_name: "unused".to_string(),
        };
        let key = Key::RawQuotes {
            provider: Provider::Massive,
            session: SessionDate::from_date(NaiveDate::from_ymd_opt(2021, 8, 23).unwrap()),
        };
        assert_eq!(
            archive.put(&key, vec![1]).await,
            Err(BucketError::Unverifiable {
                path: "data/equity/stage=raw/quotes/provider=massive/year=2021/month=08/day=23/data.csv.gz"
                    .to_string()
            })
        );
    }

    #[tokio::test]
    async fn test_an_instant_retrieval_key_is_refused_before_any_request() {
        let configuration = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .build();
        let archive = Bucket {
            s3_client: aws_sdk_s3::Client::from_conf(configuration),
            bucket_name: "unused".to_string(),
        };
        let key = Key::Ticks(TicksKey::new(
            TickKind::Quotes,
            TickProvider::Alpaca,
            SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 16).unwrap()),
        ));
        assert_eq!(
            archive.put(&key, vec![1]).await,
            Err(BucketError::Unverifiable {
                path: "data/equity/stage=parsed/ticks/kind=quotes/provider=alpaca/year=2026/month=10/day=16/data.parquet"
                    .to_string()
            })
        );
    }

    /// A key billed per byte read is refused by every general read before any request, so only `ticks` reads it.
    #[tokio::test]
    async fn test_a_key_billed_on_read_is_refused_by_every_general_read() {
        let configuration = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .build();
        let archive = Bucket {
            s3_client: aws_sdk_s3::Client::from_conf(configuration),
            bucket_name: "unused".to_string(),
        };
        let key = TicksKey::new(
            TickKind::Trades,
            TickProvider::Alpaca,
            SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 12, 4).unwrap()),
        );
        let refused = Err(BucketError::BilledOnRead {
            path: "data/equity/stage=parsed/ticks/kind=trades/provider=alpaca/year=2026/month=12/day=04/data.parquet"
                .to_string(),
        });
        assert_eq!(archive.get(&key).await, refused);
        assert_eq!(archive.get(&Key::from(key)).await, refused);
        assert_eq!(
            archive
                .get_range(&key, &EntityTag::new("\"tag\""), 0..8)
                .await
                .map(|bytes| bytes.to_vec()),
            refused.clone().map(|_: Option<Vec<u8>>| Vec::new())
        );
        assert!(matches!(
            archive.stream(&key).await,
            Err(BucketError::BilledOnRead { .. })
        ));
    }

    struct LiveKey(String);

    impl ObjectKey for LiveKey {
        fn path(&self) -> String {
            self.0.clone()
        }

        fn storage_class(&self) -> StorageClass {
            StorageClass::Standard
        }
    }

    /// A range read returns the bytes it names from the version its tag names, and refuses a rewritten object and a
    /// range running past the end.
    #[tokio::test]
    #[ignore = "writes a scratch object to the bucket AWS_S3_PROFILE_BUCKET_NAME names, which must be a development \
                bucket"]
    async fn live_a_range_reads_only_the_tagged_version_and_the_whole_range() {
        use futures_util::FutureExt;

        let bucket = std::env::var("AWS_S3_PROFILE_BUCKET_NAME").unwrap();
        assert!(
            bucket.contains("development"),
            "refusing to write a test object into {bucket}"
        );
        let configuration = aws_config::load_from_env().await;
        let profile = Bucket::profile(&configuration).unwrap();
        let key = LiveKey(format!(
            "scratch/live-range-test/{}.bin",
            uuid::Uuid::new_v4()
        ));
        let path = key.path();
        let exercised = std::panic::AssertUnwindSafe(async {
            profile
                .put(&key, b"0123456789abcdef".to_vec())
                .await
                .unwrap();
            let (length, tag) = profile.extent(&key).await.unwrap().unwrap();
            assert_eq!(length, 16);
            assert_eq!(profile.tag(&key).await.unwrap(), Some(tag.clone()));
            assert_eq!(
                profile.get_range(&key, &tag, 3..9).await,
                Ok(Bytes::from_static(b"345678"))
            );
            assert_eq!(
                profile.get_range(&key, &tag, 14..19).await,
                Err(BucketError::Get {
                    path: path.clone(),
                    reason: "2 bytes where 14..19 was asked for".to_string()
                })
            );
            profile
                .put(&key, b"fedcba9876543210".to_vec())
                .await
                .unwrap();
            match profile.get_range(&key, &tag, 3..9).await {
                Err(BucketError::Get {
                    path: refused,
                    reason,
                }) => {
                    assert_eq!(refused, path);
                    assert!(reason.contains("PreconditionFailed"), "{reason}");
                }
                other => panic!("{other:?}"),
            }
        })
        .catch_unwind()
        .await;
        let deleted = profile.delete(&key).await;
        match exercised {
            Ok(()) => {}
            Err(panic) => std::panic::resume_unwind(panic),
        }
        deleted.unwrap();
        assert_eq!(profile.extent(&key).await.unwrap(), None);
    }

    #[test]
    fn test_a_range_read_is_refused_unless_its_body_is_the_whole_range() {
        let path = || "data/a.parquet".to_string();
        let body = |length: usize| Bytes::from(vec![7; length]);
        assert_eq!(whole_range(path(), body(4), 10..14), Ok(body(4)));
        assert_eq!(
            whole_range(path(), body(3), 10..14),
            Err(BucketError::Get {
                path: path(),
                reason: "3 bytes where 10..14 was asked for".to_string()
            })
        );
        assert_eq!(
            whole_range(path(), body(5), 10..14),
            Err(BucketError::Get {
                path: path(),
                reason: "5 bytes where 10..14 was asked for".to_string()
            })
        );
    }

    #[test]
    fn test_an_absent_read_back_is_not_an_empty_one() {
        let path = || "data/a.parquet".to_string();
        assert_eq!(read_back(path(), &[1, 2], Some(vec![1, 2])), Ok(()));
        assert_eq!(
            read_back(path(), &[1, 2], Some(vec![])),
            Err(BucketError::ReadBackMismatch {
                path: path(),
                written: 2,
                read: 0
            })
        );
        assert_eq!(
            read_back(path(), &[1, 2], None),
            Err(BucketError::VanishedAfterWrite {
                path: path(),
                written: 2
            })
        );
    }
}
