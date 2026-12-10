//! Vendor bytes stored as served: fetched response pages written a line each into one gzip stream, so no response set
//! is ever held whole, under a full-object CRC64 that S3 computes.

use std::collections::HashMap;
use std::io::Write;
use std::time::Duration;

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, ChecksumType, CompletedMultipartUpload, CompletedPart,
};
use chrono::{DateTime, Utc};

use super::provenance::{MetadataEntry, Provenance, Subscription};
use super::{Bucket, BucketError};
use crate::common::heal::FoldVersion;
use crate::common::journal::RunId;
use crate::common::storage::{Key, ReferenceKey, StorageClass};

/// The length a gzip part reaches before it is uploaded.
const PART_LENGTH: usize = 64 * 1024 * 1024;

/// Attempts at uploading one part before the upload is abandoned.
const PART_ATTEMPTS: u32 = 5;

/// What the bucket holds under a key, read from its metadata: its length, the checksum S3 holds, and the fetch time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    length: u64,
    checksum: Checksum,
    /// `None` on a copy that never recorded it.
    fetched_at: Option<DateTime<Utc>>,
    /// `None` on an object no fold stamped.
    fold_version: Option<FoldVersion>,
    /// `None` on a copy that never recorded it.
    subscription: Option<Subscription>,
    /// `None` on a copy that never recorded it.
    run_id: Option<RunId>,
}

impl Stored {
    pub fn fetched_at(&self) -> Option<DateTime<Utc>> {
        self.fetched_at
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn checksum(&self) -> &Checksum {
        &self.checksum
    }

    pub fn fold_version(&self) -> Option<FoldVersion> {
        self.fold_version
    }

    pub fn subscription(&self) -> Option<Subscription> {
        self.subscription
    }

    pub fn run_id(&self) -> Option<RunId> {
        self.run_id
    }
}

/// Base64 of the CRC64/NVME over a whole object, the same whatever part size wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Crc64(String);

/// The checksum S3 holds for an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Checksum {
    FullObject(Crc64),
    /// A checksum S3 did not name as over the whole object, such as one over the parts, so no other copy can match it.
    Composite,
    Absent,
}

impl Checksum {
    fn of(checksum_type: Option<&ChecksumType>, crc64: Option<&str>) -> Self {
        match (checksum_type, crc64) {
            (Some(ChecksumType::FullObject), Some(crc64)) => {
                Self::FullObject(Crc64(crc64.to_string()))
            }
            (Some(_) | None, Some(_)) => Self::Composite,
            (Some(_) | None, None) => Self::Absent,
        }
    }
}

impl Bucket {
    /// Opens a multipart upload under `key` stamped with `provenance`, returning its id; finish or abort it, or its
    /// parts keep billing.
    async fn create_upload(
        &self,
        key: &Key,
        provenance: &Provenance,
    ) -> Result<String, BucketError> {
        let path = key.path();
        let failed = |reason: String| BucketError::Put {
            path: path.clone(),
            reason,
        };
        let created = self
            .s3_client
            .create_multipart_upload()
            .bucket(&self.bucket_name)
            .key(&path)
            .storage_class(storage_class(key))
            .checksum_algorithm(ChecksumAlgorithm::Crc64Nvme)
            .checksum_type(ChecksumType::FullObject)
            .set_metadata(Some(provenance.object_metadata()))
            .send()
            .await
            .map_err(|error| failed(aws_sdk_s3::error::DisplayErrorContext(error).to_string()))?;
        Ok(created
            .upload_id()
            .ok_or_else(|| failed("no upload id".to_string()))?
            .to_string())
    }

    /// Discards an upload and its parts; a failed abort is logged with the id to abort by hand.
    async fn abort_upload(&self, path: &str, upload_id: &str) {
        if let Err(abort) = self
            .s3_client
            .abort_multipart_upload()
            .bucket(&self.bucket_name)
            .key(path)
            .upload_id(upload_id)
            .send()
            .await
        {
            tracing::error!(
                path,
                upload_id,
                error = %aws_sdk_s3::error::DisplayErrorContext(abort),
                "Multipart upload not aborted"
            );
        }
    }

    /// What is stored under `key`, read from its metadata alone, so a Deep Archive object needs no restore.
    pub async fn stored(&self, key: &Key) -> Result<Option<Stored>, BucketError> {
        let path = key.path();
        let failed = |reason: String| BucketError::Get {
            path: path.clone(),
            reason,
        };
        match self
            .s3_client
            .head_object()
            .bucket(&self.bucket_name)
            .key(&path)
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await
        {
            Ok(response) => {
                let length = response
                    .content_length()
                    .and_then(|length| u64::try_from(length).ok())
                    .ok_or_else(|| failed("no length".to_string()))?;
                let fetched_at = fetched_at(response.metadata()).map_err(failed)?;
                let fold_version = fold_version(response.metadata()).map_err(failed)?;
                let subscription = subscription(response.metadata()).map_err(failed)?;
                let run_id = run_id(response.metadata()).map_err(failed)?;
                Ok(Some(Stored {
                    length,
                    checksum: Checksum::of(
                        response.checksum_type(),
                        response.checksum_crc64_nvme(),
                    ),
                    fetched_at,
                    fold_version,
                    subscription,
                    run_id,
                }))
            }
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_not_found()) =>
            {
                Ok(None)
            }
            Err(error) => Err(failed(
                aws_sdk_s3::error::DisplayErrorContext(error).to_string(),
            )),
        }
    }
}

/// Why a session's fetched pages were not stored.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TeeError {
    #[error("{0}")]
    Bucket(BucketError),
    /// A page holding a line break would split into two lines that are neither the page.
    #[error("{path} was sent a page holding a line break")]
    LineBreak { path: String },
    /// No page was sent, which a multipart upload cannot hold.
    #[error("{path} was sent no pages")]
    Empty { path: String },
    /// Stored at a different length than was written.
    #[error("{path} stored {stored:?} bytes where {written} were written")]
    Length {
        path: String,
        written: u64,
        stored: Option<u64>,
    },
}

/// Pages gzipped into one stream a line each, cut into parts of at least `part_length` bytes as it grows.
struct GzipLines {
    encoder: flate2::write::GzEncoder<Vec<u8>>,
    part_length: usize,
    lines: u64,
}

impl GzipLines {
    fn new(part_length: usize) -> Self {
        Self {
            encoder: flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default()),
            part_length,
            lines: 0,
        }
    }

    /// Appends `line` and its line break, returning a part once the compressed bytes reach `part_length`.
    fn push(&mut self, line: &[u8]) -> Result<Option<Vec<u8>>, LineBreak> {
        if line.contains(&b'\n') {
            return Err(LineBreak);
        }
        self.encoder
            .write_all(line)
            .and_then(|()| self.encoder.write_all(b"\n"))
            .expect("writing to a vector cannot fail");
        self.lines += 1;
        Ok((self.encoder.get_ref().len() >= self.part_length)
            .then(|| std::mem::take(self.encoder.get_mut())))
    }

    /// The last part, holding the stream's trailer, or `None` when no line was pushed.
    fn finish(self) -> Option<Vec<u8>> {
        let lines = self.lines;
        let rest = self
            .encoder
            .finish()
            .expect("writing to a vector cannot fail");
        (lines > 0).then_some(rest)
    }
}

/// A page refused for holding a line break.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LineBreak;

/// One multipart upload under a key, its parts uploaded as they come; finish or abort it, or its parts keep billing.
pub(crate) struct Upload {
    archive: Bucket,
    key: Key,
    upload_id: String,
    parts: Vec<CompletedPart>,
    written: u64,
}

impl Upload {
    /// Opens an upload under `key` stamped with `provenance`.
    pub(crate) async fn open(
        archive: &Bucket,
        key: Key,
        provenance: &Provenance,
    ) -> Result<Self, TeeError> {
        let upload_id = archive
            .create_upload(&key, provenance)
            .await
            .map_err(TeeError::Bucket)?;
        Ok(Self {
            archive: archive.clone(),
            key,
            upload_id,
            parts: Vec::new(),
            written: 0,
        })
    }

    pub(crate) fn path(&self) -> String {
        self.key.path()
    }

    /// Uploads `part` as the next part, retrying a failed attempt with backoff.
    pub(crate) async fn part(&mut self, part: Vec<u8>) -> Result<(), TeeError> {
        let path = self.key.path();
        let number =
            i32::try_from(self.parts.len() + 1).expect("an upload holds at most 10,000 parts");
        let length = part.len() as u64;
        let body = bytes::Bytes::from(part);
        let mut attempt = 1;
        let uploaded = loop {
            match self
                .archive
                .s3_client
                .upload_part()
                .bucket(&self.archive.bucket_name)
                .key(&path)
                .upload_id(&self.upload_id)
                .part_number(number)
                .checksum_algorithm(ChecksumAlgorithm::Crc64Nvme)
                .body(ByteStream::from(body.clone()))
                .send()
                .await
            {
                Ok(uploaded) => break uploaded,
                Err(error) if attempt < PART_ATTEMPTS => {
                    tracing::warn!(path, part = number, attempt, error = %aws_sdk_s3::error::DisplayErrorContext(error), "Retrying a part");
                    tokio::time::sleep(Duration::from_secs(2_u64.pow(attempt))).await;
                    attempt += 1;
                }
                Err(error) => return Err(put_failed(&path, error)),
            }
        };
        self.parts.push(
            CompletedPart::builder()
                .part_number(number)
                .set_e_tag(uploaded.e_tag().map(String::from))
                .set_checksum_crc64_nvme(uploaded.checksum_crc64_nvme().map(String::from))
                .build(),
        );
        self.written += length;
        Ok(())
    }

    /// Uploads `last` and completes the object, aborting the upload on any failure, then refuses it unless it is
    /// stored at the length written.
    pub(crate) async fn finish(mut self, last: Vec<u8>) -> Result<Stored, TeeError> {
        let path = self.key.path();
        let completed = match self.part(last).await {
            Ok(()) => self.complete().await,
            Err(error) => Err(error),
        };
        if let Err(error) = completed {
            self.abort().await;
            return Err(error);
        }
        match self
            .archive
            .stored(&self.key)
            .await
            .map_err(TeeError::Bucket)?
        {
            Some(stored) if stored.length == self.written => Ok(stored),
            stored => Err(TeeError::Length {
                path,
                written: self.written,
                stored: stored.map(|stored| stored.length),
            }),
        }
    }

    /// Discards the upload and its parts; a failed abort is logged with the id to abort by hand.
    pub(crate) async fn abort(self) {
        self.archive
            .abort_upload(&self.key.path(), &self.upload_id)
            .await;
    }

    async fn complete(&mut self) -> Result<(), TeeError> {
        let path = self.key.path();
        self.archive
            .s3_client
            .complete_multipart_upload()
            .bucket(&self.archive.bucket_name)
            .key(&path)
            .upload_id(&self.upload_id)
            .checksum_type(ChecksumType::FullObject)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(std::mem::take(&mut self.parts)))
                    .build(),
            )
            .send()
            .await
            .map_err(|error| put_failed(&path, error))?;
        Ok(())
    }
}

/// A session's fetched pages being stored under one raw key, a line each, replacing whatever the key held.
pub struct RawWriter {
    upload: Upload,
    lines: GzipLines,
}

impl Bucket {
    /// Opens an upload under `key` stamped with `provenance`; finish or abort it, or its parts keep billing.
    pub async fn begin_raw(
        &self,
        key: Key,
        provenance: &Provenance,
    ) -> Result<RawWriter, TeeError> {
        Ok(RawWriter {
            upload: Upload::open(self, key, provenance).await?,
            lines: GzipLines::new(PART_LENGTH),
        })
    }
}

impl Bucket {
    /// Stores a reference snapshot's response bodies as served, one per line, under its raw key.
    pub async fn store_responses(
        &self,
        key: ReferenceKey,
        provenance: &Provenance,
        bodies: &[Vec<u8>],
    ) -> Result<Stored, TeeError> {
        let mut writer = self.begin_raw(Key::RawReference(key), provenance).await?;
        for body in bodies {
            if let Err(error) = writer.push_line(body).await {
                writer.abort().await;
                return Err(error);
            }
        }
        writer.finish().await
    }
}

impl RawWriter {
    /// Appends one page as a line, uploading a part whenever enough has accumulated.
    pub async fn push_line(&mut self, page: &[u8]) -> Result<(), TeeError> {
        match self.lines.push(page) {
            Ok(Some(part)) => self.upload.part(part).await,
            Ok(None) => Ok(()),
            Err(LineBreak) => Err(TeeError::LineBreak {
                path: self.upload.path(),
            }),
        }
    }

    /// Uploads the last part and completes the object, aborting the upload on any failure.
    pub async fn finish(self) -> Result<Stored, TeeError> {
        match self.lines.finish() {
            Some(last) => self.upload.finish(last).await,
            None => {
                let path = self.upload.path();
                self.upload.abort().await;
                Err(TeeError::Empty { path })
            }
        }
    }

    /// Discards the upload and its parts; a failed abort is logged with the id to abort by hand.
    pub async fn abort(self) {
        self.upload.abort().await;
    }
}

fn put_failed<E: std::error::Error + 'static>(path: &str, error: E) -> TeeError {
    TeeError::Bucket(BucketError::Put {
        path: path.to_string(),
        reason: aws_sdk_s3::error::DisplayErrorContext(error).to_string(),
    })
}

/// The fetch time an object's metadata records, refusing a stamp that is present but unreadable.
fn fetched_at(metadata: Option<&HashMap<String, String>>) -> Result<Option<DateTime<Utc>>, String> {
    metadata
        .and_then(|metadata| metadata.get(<&str>::from(MetadataEntry::FetchedAt)))
        .map(|raw| {
            DateTime::parse_from_rfc3339(raw)
                .map(|instant| instant.with_timezone(&Utc))
                .map_err(|error| format!("fetch time {raw:?} unreadable: {error}"))
        })
        .transpose()
}

/// The fold an object's metadata records, refusing a stamp that is present but unreadable.
fn fold_version(metadata: Option<&HashMap<String, String>>) -> Result<Option<FoldVersion>, String> {
    metadata
        .and_then(|metadata| metadata.get(<&str>::from(MetadataEntry::FoldVersion)))
        .map(|raw| {
            raw.parse()
                .map_err(|error| format!("fold version {raw:?} unreadable: {error}"))
        })
        .transpose()
}

/// The run an object's metadata records as its writer, refusing one that is present but no run id.
fn run_id(metadata: Option<&HashMap<String, String>>) -> Result<Option<RunId>, String> {
    metadata
        .and_then(|metadata| metadata.get(<&str>::from(MetadataEntry::RunId)))
        .map(|raw| {
            raw.parse()
                .map(RunId::new)
                .map_err(|_| format!("run id {raw:?} is no run id"))
        })
        .transpose()
}

/// The subscription an object's metadata records, refusing one that is present but names none.
fn subscription(
    metadata: Option<&HashMap<String, String>>,
) -> Result<Option<Subscription>, String> {
    metadata
        .and_then(|metadata| metadata.get(<&str>::from(MetadataEntry::Subscription)))
        .map(|raw| {
            raw.parse()
                .map_err(|_| format!("subscription {raw:?} names none"))
        })
        .transpose()
}

pub(crate) fn storage_class(key: &Key) -> aws_sdk_s3::types::StorageClass {
    match key.storage_class() {
        StorageClass::Standard => aws_sdk_s3::types::StorageClass::Standard,
        StorageClass::GlacierInstantRetrieval => aws_sdk_s3::types::StorageClass::GlacierIr,
        StorageClass::DeepArchive => aws_sdk_s3::types::StorageClass::DeepArchive,
    }
}

#[cfg(test)]
mod tests {
    use proptest::strategy::Strategy;

    use super::*;

    #[test]
    fn test_a_fetch_stamp_is_read_absent_or_refused_never_dropped() {
        let stamped = |raw: &str| HashMap::from([("fund.fetched_at".to_string(), raw.to_string())]);
        assert_eq!(
            fetched_at(Some(&stamped("2026-10-02T20:00:00-04:00")))
                .map(|instant| instant.map(|instant| instant.to_rfc3339())),
            Ok(Some("2026-10-03T00:00:00+00:00".to_string()))
        );
        assert_eq!(fetched_at(None), Ok(None));
        assert_eq!(fetched_at(Some(&HashMap::new())), Ok(None));
        assert!(fetched_at(Some(&stamped("yesterday"))).is_err());
    }

    #[test]
    fn test_a_fold_stamp_is_read_absent_or_refused_never_dropped() {
        let stamped =
            |raw: &str| HashMap::from([("fund.fold_version".to_string(), raw.to_string())]);
        assert_eq!(
            fold_version(Some(&stamped("3"))).map(|fold| fold.map(|fold| fold.to_string())),
            Ok(Some("3".to_string()))
        );
        assert_eq!(fold_version(None), Ok(None));
        assert_eq!(fold_version(Some(&HashMap::new())), Ok(None));
        assert!(fold_version(Some(&stamped("0"))).is_err());
        assert!(fold_version(Some(&stamped("latest"))).is_err());
    }

    #[test]
    fn test_a_run_id_is_read_absent_or_refused_never_dropped() {
        let stamped = |raw: &str| HashMap::from([("fund.run_id".to_string(), raw.to_string())]);
        assert_eq!(
            run_id(Some(&stamped("00000000-0000-0000-0000-000000000007"))),
            Ok(Some(RunId::new(uuid::Uuid::from_u128(7))))
        );
        assert_eq!(run_id(Some(&HashMap::new())), Ok(None));
        assert!(run_id(Some(&stamped("seven"))).is_err());
    }

    #[test]
    fn test_a_subscription_is_read_absent_or_refused_never_dropped() {
        let stamped =
            |raw: &str| HashMap::from([("fund.subscription".to_string(), raw.to_string())]);
        assert_eq!(
            subscription(Some(&stamped("stocks_advanced"))),
            Ok(Some(Subscription::StocksAdvanced))
        );
        assert_eq!(subscription(Some(&HashMap::new())), Ok(None));
        assert!(subscription(Some(&stamped("free"))).is_err());
    }

    #[test]
    fn test_only_a_full_object_checksum_is_kept_as_one() {
        assert_eq!(
            Checksum::of(Some(&ChecksumType::FullObject), Some("AAAAAAAAAAA=")),
            Checksum::FullObject(Crc64("AAAAAAAAAAA=".to_string()))
        );
        assert_eq!(
            Checksum::of(Some(&ChecksumType::Composite), Some("AAAAAAAAAAA=-3")),
            Checksum::Composite
        );
        assert_eq!(
            Checksum::of(None, Some("AAAAAAAAAAA=")),
            Checksum::Composite
        );
        assert_eq!(
            Checksum::of(Some(&ChecksumType::FullObject), None),
            Checksum::Absent
        );
    }

    /// Every part `GzipLines` cut for `lines`, the last included.
    fn gzip_parts(lines: &[Vec<u8>], part_length: usize) -> Vec<Vec<u8>> {
        let mut gzip = GzipLines::new(part_length);
        let mut parts: Vec<Vec<u8>> = lines
            .iter()
            .filter_map(|line| gzip.push(line).unwrap())
            .collect();
        parts.extend(gzip.finish());
        parts
    }

    fn gunzip(parts: &[Vec<u8>]) -> Vec<u8> {
        let mut text = Vec::new();
        std::io::Read::read_to_end(
            &mut flate2::read::GzDecoder::new(&parts.concat()[..]),
            &mut text,
        )
        .unwrap();
        text
    }

    #[test]
    fn test_pages_are_stored_a_line_each() {
        let parts = gzip_parts(
            &[
                br#"{"quotes":{}}"#.to_vec(),
                br#"{"next_page_token":null}"#.to_vec(),
            ],
            1 << 20,
        );
        assert_eq!(parts.len(), 1);
        assert_eq!(
            gunzip(&parts),
            b"{\"quotes\":{}}\n{\"next_page_token\":null}\n"
        );
    }

    #[test]
    fn test_a_page_holding_a_line_break_is_refused() {
        assert_eq!(GzipLines::new(1 << 20).push(b"{}\n{}"), Err(LineBreak));
    }

    #[test]
    fn test_no_pages_is_no_part() {
        assert_eq!(GzipLines::new(1 << 20).finish(), None);
    }

    proptest::proptest! {
        /// However the stream is cut, every part but the last reaches the part length and together they unzip to the
        /// pages in order, a line each.
        #[test]
        fn property_parts_unzip_to_the_pages(
            lines in proptest::collection::vec(proptest::collection::vec(0_u8..=255, 0..2_000).prop_map(|line| line.into_iter().filter(|byte| *byte != b'\n').collect::<Vec<_>>()), 1..40),
            part_length in 1_usize..4_000,
        ) {
            let parts = gzip_parts(&lines, part_length);
            for part in &parts[..parts.len() - 1] {
                proptest::prop_assert!(part.len() >= part_length);
            }
            let mut expected = Vec::new();
            for line in &lines {
                expected.extend_from_slice(line);
                expected.push(b'\n');
            }
            proptest::prop_assert_eq!(gunzip(&parts), expected);
        }
    }
}
