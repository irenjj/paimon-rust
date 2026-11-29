// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Distributed backfill of new, nullable columns in native Data Evolution tables.
//!
//! Plan against the main branch of a filesystem-managed table. Send the shared
//! [BackfillSpec] and one [BackfillUnit] to each worker. Workers use their own
//! table handle and storage credentials. Pass one winning [BackfillResult] per
//! unit to [commit_backfill]. These types use a versioned Serde representation
//! for transport between trusted participants running the same bridge version.
//!
//! Use shared storage with consistent reads and listings and atomic
//! create-if-absent for complete metadata files.
//!
//! The caller must retain the baseline and all eligible worker files, and
//! exclude concurrent table mutations (including DDL, compaction, and cleanup)
//! during publication and recovery. The bridge cannot fence other Paimon
//! clients. It detects a stale baseline before publication and uses immutable
//! schema creation and a snapshot CAS as additional safeguards.
//!
//! The schema becomes discoverable by the filesystem catalog just before the
//! snapshot CAS. An unpinned reader may see the added nullable fields with
//! NULL values during this window. A reader using the schema of its pinned
//! snapshot sees either the complete old view or the complete new view. A
//! failed or uncertain CAS can leave the schema visible without the backfill.
//! The bridge retains it because another reader or snapshot may already use it.
//!
//! Retain the plan and the exact winners for replay. A replay can finish a
//! schema-only publication while the baseline is still current or recover a
//! successful commit while its successor snapshot is retained. Once another
//! snapshot wins the CAS, the operation cannot rebase. An installed schema
//! in that case needs operator reconciliation before resuming normal mutations.
//!
//! A failed worker cleans up private files on a best-effort basis. Cancelled,
//! failed and losing attempts, as well as unpublished commit metadata, may
//! leave orphans. Use reference-aware orphan cleanup with a retention window
//! covering all live jobs and recovery. Never abort candidate files after an
//! uncertain publication. Ordinary snapshot expiry does not find files that
//! were never referenced.
//!
//! The commit is a Data Evolution APPEND containing column slices. The
//! merged snapshot determines logical rows. Raw manifest and snapshot record
//! counts include physical records, and the row-ID allocator is unchanged.

use super::data_evolution_writer::DataEvolutionPartialWriter;
use super::table_scan::SnapshotScanMode;
use super::write_builder::ensure_table_write_authorized;
use super::{
    CommitMessage, RowIdPlan, SchemaManager, SnapshotCommit, Table, TableCommit, TableScan,
};
use crate::arrow::build_target_arrow_schema;
use crate::catalog::DEFAULT_MAIN_BRANCH;
use crate::spec::{
    BinaryRow, DataField, DataFileMeta, DataType, PartitionStatistics, Schema, SchemaChange,
    Snapshot, TableSchema, TableType,
};
use crate::{Error, Result};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::{pin_mut, stream, Stream, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

const WIRE_VERSION: u32 = 1;
const SCHEMA_RECEIPT: &str = "paimonRustBackfill";
const SNAPSHOT_RECEIPT: &str = "paimon-rust.backfill";

/// A new top-level column. A ROW type can contain nested fields. The planner
/// allocates both top-level and nested IDs using regular Paimon schema evolution.
#[derive(Debug, Clone)]
pub struct BackfillColumn {
    pub name: String,
    pub data_type: DataType,
}

/// The immutable part of a backfill request shared across worker processes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackfillSpec {
    version: u32,
    operation_id: String,
    table_location: String,
    snapshot_id: i64,
    schema_id: i64,
    snapshot_hash: String,
    schema_hash: String,
    added_fields: Vec<DataField>,
}

impl BackfillSpec {
    pub fn table_location(&self) -> &str {
        &self.table_location
    }

    pub fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub fn schema_id(&self) -> i64 {
        self.schema_id
    }

    /// Exact schema required for every worker batch, including field order,
    /// nested nullability, and Arrow field metadata.
    pub fn input_schema(&self) -> Result<SchemaRef> {
        build_target_arrow_schema(&self.added_fields)
    }

    fn check_table(&self, table: &Table) -> Result<()> {
        check_table_handle(table)?;
        if self.version != WIRE_VERSION
            || self.table_location != table.location()
            || self.snapshot_id <= 0
            || self.snapshot_id == i64::MAX
            || self.schema_id < 0
            || self.schema_id == i64::MAX
            || Uuid::parse_str(&self.operation_id).is_err()
        {
            return Err(invalid(
                "Invalid backfill version, table identity, or baseline",
            ));
        }
        Ok(())
    }

    fn commit_user(&self) -> String {
        format!("backfill-{}", self.operation_id)
    }

    fn check_snapshot(&self, snapshot: &Snapshot) -> Result<()> {
        if snapshot.id() != self.snapshot_id
            || snapshot.schema_id() != self.schema_id
            || fingerprint(snapshot)? != self.snapshot_hash
        {
            return Err(stale("baseline snapshot changed"));
        }
        Ok(())
    }

    async fn load_base(&self, table: &Table, snapshot: &Snapshot) -> Result<Table> {
        self.check_snapshot(snapshot)?;
        let schema = self.baseline_schema(&schema_manager(table)).await?;
        let base = table.copy_with_resolved_schema(schema.as_ref().clone(), DEFAULT_MAIN_BRANCH)?;
        check_base(&base)?;
        Ok(base)
    }

    async fn baseline_schema(&self, schemas: &SchemaManager) -> Result<Arc<TableSchema>> {
        let schema = schemas.schema(self.schema_id).await?;
        if fingerprint(schema.as_ref())? != self.schema_hash {
            return Err(stale("baseline schema changed"));
        }
        Ok(schema)
    }

    fn target_table(&self, base: &Table) -> Result<Table> {
        let columns = self.added_fields.iter().map(|field| BackfillColumn {
            name: field.name().into(),
            data_type: field.data_type().clone(),
        });
        let target = evolve_schema(base.schema(), columns)?;
        if target.fields()[base.schema().fields().len()..] != self.added_fields {
            return Err(invalid(
                "Backfill field definitions do not match the pinned schema",
            ));
        }
        base.copy_with_resolved_schema(target, DEFAULT_MAIN_BRANCH)
    }

    fn partial_writer(&self, target: &Table) -> Result<DataEvolutionPartialWriter> {
        DataEvolutionPartialWriter::for_backfill(
            target,
            self.added_fields
                .iter()
                .map(|field| field.name().into())
                .collect(),
        )
    }
}

/// One complete physical row-ID group from the pinned snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillUnit {
    /// A serialized Paimon [BinaryRow] for the partition.
    pub partition: Vec<u8>,
    pub bucket: i32,
    pub first_row_id: i64,
    pub row_count: i64,
    total_buckets: i32,
}

impl BackfillUnit {
    fn validate(&self, table: &Table, snapshot: &Snapshot) -> Result<()> {
        let partition = BinaryRow::from_serialized_bytes(&self.partition)?;
        if partition.arity() as usize != table.schema().partition_keys().len()
            || self.bucket < 0
            || (self.total_buckets > 0 && self.bucket >= self.total_buckets)
            || self.first_row_id < 0
            || self.row_count <= 0
            || !self
                .first_row_id
                .checked_add(self.row_count)
                .zip(snapshot.next_row_id())
                .is_some_and(|(end, next)| end <= next)
        {
            return Err(invalid(
                "Invalid backfill work unit partition, bucket, or row range",
            ));
        }
        Ok(())
    }
}

/// The coordinator's pinned plan. Persist it along with the elected winners
/// before calling [commit_backfill].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackfillPlan {
    spec: BackfillSpec,
    units: Vec<BackfillUnit>,
}

impl BackfillPlan {
    pub fn spec(&self) -> &BackfillSpec {
        &self.spec
    }

    pub fn units(&self) -> &[BackfillUnit] {
        &self.units
    }
}

/// A prepared worker result. It contains only data files for one work unit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackfillResult {
    version: u32,
    spec_hash: String,
    unit: BackfillUnit,
    attempt_id: String,
    files: Vec<DataFileMeta>,
}

impl BackfillResult {
    pub fn unit(&self) -> &BackfillUnit {
        &self.unit
    }

    pub fn attempt_id(&self) -> &str {
        &self.attempt_id
    }

    pub fn files(&self) -> &[DataFileMeta] {
        &self.files
    }
}

/// Enumerate complete physical work units without writing table metadata.
/// The baseline must be a nonempty snapshot at the current schema and head.
pub async fn plan_backfill(
    table: &Table,
    snapshot_id: i64,
    schema_id: i64,
    columns: Vec<BackfillColumn>,
) -> Result<BackfillPlan> {
    check_base(table)?;
    if snapshot_id <= 0 || snapshot_id == i64::MAX || schema_id < 0 || schema_id == i64::MAX {
        return Err(invalid("Invalid backfill baseline snapshot or schema ID"));
    }
    let snapshot = latest_snapshot(table).await?;
    let schemas = schema_manager(table);
    if snapshot.id() != snapshot_id
        || snapshot.schema_id() != schema_id
        || latest_schema_id(&schemas).await? != schema_id
    {
        return Err(stale("baseline snapshot or schema ID is no longer current"));
    }
    let schema = schemas.schema(schema_id).await?;
    if schema.id() != schema_id {
        return Err(stale("baseline schema file has a different ID"));
    }
    let base = table.copy_with_resolved_schema(schema.as_ref().clone(), DEFAULT_MAIN_BRANCH)?;
    check_base(&base)?;
    let target = evolve_schema(base.schema(), columns)?;
    let spec = BackfillSpec {
        version: WIRE_VERSION,
        operation_id: Uuid::new_v4().to_string(),
        table_location: table.location().into(),
        snapshot_id,
        schema_id,
        snapshot_hash: fingerprint(&snapshot)?,
        schema_hash: fingerprint(base.schema())?,
        added_fields: target.fields()[base.schema().fields().len()..].to_vec(),
    };
    spec.partial_writer(&base.copy_with_resolved_schema(target, DEFAULT_MAIN_BRANCH)?)?;
    let units = plan_units(&base, &snapshot).await?;
    if units.is_empty() {
        return Err(invalid(
            "Backfill requires at least one physical row-ID group",
        ));
    }
    Ok(BackfillPlan { spec, units })
}

/// Write only the new columns for one planned unit. Concatenated batches must
/// be in increasing physical row-ID order and include a position for every
/// physical row, including deleted rows (use NULL placeholders for them).
///
/// Attempt IDs are 1–64 ASCII letters, digits, hyphens or underscores.
/// Retries stage fresh file names, including when an attempt ID is reused.
/// This function does not publish schema, manifest or snapshot metadata.
pub async fn write_backfill_unit(
    table: &Table,
    spec: &BackfillSpec,
    unit: &BackfillUnit,
    attempt_id: &str,
    batches: impl Stream<Item = Result<RecordBatch>>,
) -> Result<BackfillResult> {
    spec.check_table(table)?;
    let snapshot = table
        .snapshot_manager()
        .get_snapshot(spec.snapshot_id)
        .await?;
    let base = spec.load_base(table, &snapshot).await?;
    unit.validate(&base, &snapshot)?;
    let target = spec.target_table(&base)?;
    let spec_hash = fingerprint(spec)?;
    let prefix = attempt_prefix(&target, &spec_hash, unit, attempt_id)?;
    let schema = spec.input_schema()?;
    let mut writer = spec.partial_writer(&target)?;
    writer.set_backfill_file_prefix(prefix);

    pin_mut!(batches);
    let result = async {
        let mut rows = 0;
        while let Some(batch) = batches.try_next().await? {
            if batch.schema() != schema {
                return Err(invalid(
                    "Backfill batch schema must exactly match the new columns",
                ));
            }
            rows = i64::try_from(batch.num_rows())
                .ok()
                .and_then(|n| n.checked_add(rows))
                .filter(|&total| total <= unit.row_count)
                .ok_or_else(|| invalid("Backfill batch stream exceeds the unit row count"))?;
            writer
                .write_partial_batch(
                    unit.partition.clone(),
                    unit.bucket,
                    unit.first_row_id,
                    spec.snapshot_id,
                    batch,
                )
                .await?;
        }
        if rows != unit.row_count {
            return Err(invalid(format!(
                "Backfill expected {} rows, received {rows}",
                unit.row_count
            )));
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        writer.abort().await;
        return Err(error);
    }

    let mut messages = writer.prepare_commit().await?;
    let [message] = messages.as_mut_slice() else {
        return Err(invalid(
            "Backfill writer did not produce files for exactly one unit",
        ));
    };
    let mut files = std::mem::take(&mut message.new_files);
    files.sort_unstable_by(|left, right| left.file_name.cmp(&right.file_name));
    Ok(BackfillResult {
        version: WIRE_VERSION,
        spec_hash,
        unit: unit.clone(),
        attempt_id: attempt_id.into(),
        files,
    })
}

/// Publish the new schema and one snapshot that references the winning files.
/// The return value is the published snapshot ID, including on an exact replay.
/// See the module's publication and recovery contract before calling.
pub async fn commit_backfill(
    table: &Table,
    plan: &BackfillPlan,
    winners: &[BackfillResult],
) -> Result<i64> {
    let spec = plan.spec();
    spec.check_table(table)?;
    let spec_hash = fingerprint(spec)?;
    let mut winners = winners.iter().collect::<Vec<_>>();
    winners.sort_unstable_by_key(|result| result.unit.first_row_id);
    if plan.units.is_empty()
        || winners.len() != plan.units.len()
        || winners
            .windows(2)
            .any(|pair| pair[0].unit.first_row_id == pair[1].unit.first_row_id)
        || winners.iter().zip(&plan.units).any(|(result, unit)| {
            result.version != WIRE_VERSION || result.spec_hash != spec_hash || result.unit != *unit
        })
    {
        return Err(invalid(
            "Backfill winners must match every planned work unit exactly once",
        ));
    }

    // Binding the exact metadata to both objects prevents a retry with a changed
    // selection from claiming or completing the first operation's publication.
    let receipt = fingerprint(&(spec, &winners))?;
    let commit_user = spec.commit_user();
    if let Some(id) = find_publication(table, spec, &commit_user, &receipt).await? {
        return Ok(id);
    }
    let snapshot = latest_snapshot(table).await?;
    let base = spec.load_base(table, &snapshot).await?;
    let target = spec.target_table(&base)?;
    let publication = Arc::new(BackfillPublication::new(
        target.clone(),
        spec.clone(),
        &receipt,
    )?);
    publication.check_schema_head().await?;
    if plan_units(&base, &snapshot).await? != plan.units {
        return Err(invalid("Backfill plan does not cover the pinned snapshot"));
    }

    let layout = spec.partial_writer(&target)?;
    let messages = validate_files(&target, &layout, &spec_hash, &winners).await?;
    let committer = TableCommit::new(target, commit_user.clone())
        .with_snapshot_properties(HashMap::from([(SNAPSHOT_RECEIPT.into(), receipt.clone())]))
        .with_backfill_publication(publication);

    let outcome = committer
        .commit_if_latest_snapshot(messages, spec.snapshot_id)
        .await;
    match find_publication(table, spec, &commit_user, &receipt).await {
        Ok(Some(id)) => Ok(id),
        Ok(None) => {
            outcome?;
            Err(unknown_publication(None))
        }
        Err(error) => Err(error),
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn stale(reason: &str) -> Error {
    invalid(format!("Stale backfill: {reason}"))
}

fn unknown_publication(cause: Option<Error>) -> Error {
    Error::UnexpectedError {
        message: "Backfill publication could not be verified. Retain the plan and exact winners and retry.".into(),
        source: cause.map(|error| Box::new(error) as _),
    }
}

fn json_error(error: serde_json::Error) -> Error {
    Error::DataInvalid {
        message: "Invalid backfill metadata JSON".into(),
        source: Some(Box::new(error)),
    }
}

fn fingerprint(value: &impl Serialize) -> Result<String> {
    let mut canonical = serde_json::to_value(value).map_err(json_error)?;
    canonical.sort_all_objects();
    let bytes = serde_json::to_vec(&canonical).map_err(json_error)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn check_table_handle(table: &Table) -> Result<()> {
    if table.rest_table_uuid().is_some() || !table.is_main_branch() || table.is_branch_reference() {
        return Err(Error::Unsupported {
            message: "Backfill requires the main branch of a filesystem-managed table".into(),
        });
    }
    ensure_table_write_authorized(table)
}

fn check_base(table: &Table) -> Result<()> {
    check_table_handle(table)?;
    let schema = table.schema();
    let options = schema.core_options();
    if !schema.primary_keys().is_empty() {
        return Err(Error::Unsupported {
            message: "Backfill does not support primary-key tables".into(),
        });
    }
    if options.table_type()? != TableType::Table
        || !options.data_evolution_enabled()
        || !options.row_tracking_enabled()
    {
        return Err(Error::Unsupported {
            message: "Backfill requires a native append table with Data Evolution and row tracking enabled".into(),
        });
    }
    if schema
        .options()
        .get("data-file.external-paths")
        .is_some_and(|paths| !paths.is_empty())
        || options.data_file_path_directory().is_some_and(|directory| {
            directory.contains([':', '\\'])
                || directory.starts_with('/')
                || directory.split('/').any(|part| matches!(part, "." | ".."))
        })
    {
        return Err(Error::Unsupported {
            message: "Backfill requires data paths under the table location".into(),
        });
    }
    Ok(())
}

fn evolve_schema(
    base: &TableSchema,
    columns: impl IntoIterator<Item = BackfillColumn>,
) -> Result<TableSchema> {
    let changes = columns
        .into_iter()
        .map(|column| {
            if Schema::contains_blob_type(&column.data_type) {
                return Err(Error::Unsupported {
                    message: format!(
                        "Backfill does not support new Blob column '{}'",
                        column.name
                    ),
                });
            }
            if column.name.trim().is_empty() {
                return Err(invalid("Backfill column names cannot be empty"));
            }
            Ok(SchemaChange::add_column(column.name, column.data_type))
        })
        .collect::<Result<Vec<_>>>()?;
    if changes.is_empty() {
        return Err(invalid("Backfill requires at least one new column"));
    }
    if base.highest_field_id() >= i32::MAX / 2 {
        return Err(invalid("Backfill has no available user field IDs"));
    }
    let target = base.apply_changes(changes)?;
    if !target.fields().starts_with(base.fields()) || target.options() != base.options() {
        return Err(invalid("Backfill may only append new columns"));
    }
    target.validate_resolved_structure()?;
    build_target_arrow_schema(&target.fields()[base.fields().len()..])?;
    Ok(target)
}

fn schema_manager(table: &Table) -> SchemaManager {
    SchemaManager::new(table.file_io().clone(), table.location().into())
}

async fn latest_schema_id(schemas: &SchemaManager) -> Result<i64> {
    schemas
        .list_all_ids()
        .await?
        .last()
        .copied()
        .ok_or_else(|| stale("table has no stored schema"))
}

async fn latest_snapshot(table: &Table) -> Result<Snapshot> {
    table
        .snapshot_manager()
        .get_latest_snapshot()
        .await?
        .ok_or_else(|| stale("table has no snapshot"))
}

async fn plan_units(table: &Table, snapshot: &Snapshot) -> Result<Vec<BackfillUnit>> {
    let scan = TableScan::new(table, None, vec![], None, None, None);
    let plan = scan
        .plan_selected_snapshot(snapshot.clone(), SnapshotScanMode::All)
        .await?;
    RowIdPlan::from_plan(plan)?
        .groups()
        .iter()
        .map(|(first, last, split)| {
            let count = last
                .checked_sub(*first)
                .and_then(|n| n.checked_add(1))
                .ok_or_else(|| invalid("Overflow in backfill work unit row count"))?;
            let unit = BackfillUnit {
                partition: split.partition().to_serialized_bytes(),
                bucket: split.bucket(),
                first_row_id: *first,
                row_count: count,
                total_buckets: split.total_buckets(),
            };
            unit.validate(table, snapshot)?;
            Ok(unit)
        })
        .collect()
}

fn attempt_prefix(
    table: &Table,
    spec_hash: &str,
    unit: &BackfillUnit,
    attempt: &str,
) -> Result<String> {
    if attempt.is_empty()
        || attempt.len() > 64
        || !attempt
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(invalid("Invalid backfill attempt ID"));
    }
    let options = table.schema().core_options();
    let prefix = options.data_file_prefix();
    if prefix.contains(['/', '\\', ':']) || prefix.chars().any(char::is_control) {
        return Err(invalid("Invalid backfill data file prefix"));
    }
    Ok(format!(
        "{prefix}backfill-{spec_hash}-{}-{attempt}-",
        unit.first_row_id
    ))
}

async fn validate_files(
    table: &Table,
    layout: &DataEvolutionPartialWriter,
    spec_hash: &str,
    winners: &[&BackfillResult],
) -> Result<Vec<CommitMessage>> {
    let expected = layout.backfill_file_layout().collect::<Vec<_>>();
    let mut paths = Vec::new();
    let mut names = HashSet::new();
    let mut messages = BTreeMap::new();
    for result in winners {
        let unit = &result.unit;
        let prefix = attempt_prefix(table, spec_hash, unit, &result.attempt_id)?;
        let bucket_path = table.data_file_bucket_path(&unit.partition, unit.bucket)?;
        if result.files.len() != expected.len() {
            return Err(invalid(
                "Backfill result does not cover the expected column files",
            ));
        }
        let mut seen = HashSet::new();
        for file in &result.files {
            let column_group = expected.iter().position(|(format, cols)| {
                file.write_cols.as_deref() == Some(cols)
                    && file
                        .file_name
                        .strip_prefix(&prefix)
                        .and_then(|tail| tail.split_once("-0."))
                        .is_some_and(|(uuid, suffix)| {
                            // Match the writer's canonical UUID and a single file per set.
                            Uuid::parse_str(uuid).is_ok_and(|id| id.to_string() == uuid)
                                && suffix == *format
                        })
            });
            if !column_group.is_some_and(|group| seen.insert(group))
                || !names.insert(&file.file_name)
                || file.schema_id != table.schema().id()
                || file.first_row_id != Some(unit.first_row_id)
                || file.row_count != unit.row_count
                || file.file_size <= 0
                || file.level != 0
                || file.file_source != Some(0)
                || file.delete_row_count != Some(0)
                || file.external_path.is_some()
                || !file.extra_files.is_empty()
                || file.embedded_index.is_some()
            {
                return Err(invalid("Invalid or duplicate backfill data file metadata"));
            }
            paths.push((
                format!("{bucket_path}/{}", file.file_name),
                file.file_size as u64,
            ));
        }
        let message = messages
            .entry((&unit.partition, unit.bucket))
            .or_insert_with(|| {
                // The snapshot CAS enforces an exact base. Existing-row file
                // alignment is still validated by TableCommit.
                let mut message = CommitMessage::new(unit.partition.clone(), unit.bucket, vec![]);
                if unit.total_buckets != table.schema().core_options().bucket() {
                    message.total_buckets = Some(unit.total_buckets);
                }
                message
            });
        message.new_files.extend(result.files.iter().cloned());
    }

    stream::iter(paths)
        .map(|(path, size)| async move {
            let status = table.file_io().get_status(&path).await?;
            if status.is_dir || status.size != size {
                return Err(invalid(format!("Backfill file size mismatch: '{path}'")));
            }
            Ok(())
        })
        .buffer_unordered(32)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(messages.into_values().collect())
}

async fn find_publication(
    table: &Table,
    spec: &BackfillSpec,
    commit_user: &str,
    receipt: &str,
) -> Result<Option<i64>> {
    match table
        .snapshot_manager()
        .get_snapshot(spec.snapshot_id + 1)
        .await
    {
        Ok(snapshot) => {
            if snapshot.commit_user() == commit_user
                && snapshot.schema_id() == spec.schema_id + 1
                && snapshot
                    .properties()
                    .and_then(|props| props.get(SNAPSHOT_RECEIPT))
                    .is_some_and(|value| value == receipt)
            {
                Ok(Some(snapshot.id()))
            } else {
                Err(stale(
                    "the successor snapshot is occupied by a different commit",
                ))
            }
        }
        Err(Error::SnapshotNotExist { .. }) => Ok(None),
        Err(error) => Err(unknown_publication(Some(error))),
    }
}

struct BackfillPublication {
    target: Table,
    spec: BackfillSpec,
    receipt: String,
    schema_bytes: Bytes,
}

impl BackfillPublication {
    fn new(target: Table, spec: BackfillSpec, receipt: &str) -> Result<Self> {
        // Paimon readers parse the known schema fields and ignore this extension.
        // Keep it outside schema options so it has no effect on later DDL.
        let mut json = serde_json::to_value(target.schema()).map_err(json_error)?;
        json[SCHEMA_RECEIPT] = serde_json::Value::String(receipt.into());
        let schema_bytes = Bytes::from(serde_json::to_vec(&json).map_err(json_error)?);
        Ok(Self {
            target,
            spec,
            receipt: receipt.into(),
            schema_bytes,
        })
    }

    /// True when this exact operation already installed its schema.
    async fn check_schema_head(&self) -> Result<bool> {
        let schemas = schema_manager(&self.target);
        let latest = latest_schema_id(&schemas).await?;
        if latest == self.spec.schema_id {
            return Ok(false);
        }
        let target = self.target.schema();
        if latest == target.id() {
            let input = self
                .target
                .file_io()
                .new_input(&schemas.schema_path(latest))?;
            let mut value: serde_json::Value =
                serde_json::from_slice(&input.read().await?).map_err(json_error)?;
            let receipt = value
                .as_object_mut()
                .and_then(|schema| schema.remove(SCHEMA_RECEIPT));
            if receipt.as_ref().and_then(serde_json::Value::as_str) == Some(self.receipt.as_str()) {
                let written: TableSchema = serde_json::from_value(value).map_err(json_error)?;
                if target.has_same_definition(&written) && target.options() == written.options() {
                    return Ok(true);
                }
            }
        }
        Err(stale("the latest schema has changed"))
    }
}

#[async_trait::async_trait]
impl SnapshotCommit for BackfillPublication {
    async fn commit(
        &self,
        _base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        _branch: &str,
        _statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        self.spec
            .check_snapshot(&latest_snapshot(&self.target).await?)?;
        let schemas = schema_manager(&self.target);
        self.spec.baseline_schema(&schemas).await?;
        if !self.check_schema_head().await? {
            let path = schemas.schema_path(self.target.schema().id());
            self.target
                .file_io()
                .write_atomic_if_not_exists(&path, self.schema_bytes.clone())
                .await?;
        }
        if !self.check_schema_head().await? {
            return Err(stale("the target schema was not visible after publication"));
        }
        self.target
            .snapshot_manager()
            .commit_snapshot(snapshot)
            .await
    }
}

#[cfg(test)]
mod tests;
