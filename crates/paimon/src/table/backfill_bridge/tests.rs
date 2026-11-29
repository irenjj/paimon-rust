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

use super::*;
use crate::common::CatalogOptions;
use crate::io::{FileIOBuilder, FileIOProvider};
use crate::spec::{BlobType, FloatType, IntType, RowType, VarCharType, VectorType};
use crate::table::snapshot_manifest::read_snapshot_entries;
use crate::{Catalog, FileSystemCatalog, TableWrite};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Int32Array, Int64Array, LargeBinaryArray,
    StringArray, StructArray,
};
use arrow_schema::DataType as ArrowType;
use opendal::{ErrorKind, Operator};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::de::DeserializeOwned;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

fn int() -> DataType {
    DataType::Int(IntType::new())
}

fn string() -> DataType {
    DataType::VarChar(VarCharType::string_type())
}

fn columns() -> Vec<BackfillColumn> {
    vec![
        BackfillColumn {
            name: "embedding".into(),
            data_type: DataType::Vector(
                VectorType::new(2, DataType::Float(FloatType::new())).unwrap(),
            ),
        },
        BackfillColumn {
            name: "detail".into(),
            data_type: DataType::Row(RowType::new(vec![
                DataField::new(0, "code".into(), int()),
                DataField::new(1, "note".into(), string()),
            ])),
        },
        BackfillColumn {
            name: "label".into(),
            data_type: string(),
        },
    ]
}

fn fixture_schema(dedicated_vector: bool, deletion_vectors: bool) -> Schema {
    let mut builder = Schema::builder()
        .column("id", int())
        .column("payload", DataType::Blob(BlobType::new()))
        .column("region", string())
        .partition_keys(["region"])
        .option("data-evolution.enabled", "true")
        .option("row-tracking.enabled", "true")
        .option("deletion-vectors.enabled", deletion_vectors.to_string())
        .option("data-evolution.row-sidecar.enabled", "true")
        .option("target-file-size", "1 B")
        .option("compaction.min.file-num", "2");
    if dedicated_vector {
        builder = builder
            .option("vector.file.format", "parquet")
            .option("vector.target-file-size", "1 B");
    }
    builder.build().unwrap()
}

fn payload(id: i32) -> Option<Vec<u8>> {
    (id % 2 == 0).then(|| format!("blob-{id}").into_bytes())
}

async fn append(table: &Table, first_id: i32) {
    // Disable automatic maintenance only while establishing the fixture. The
    // persisted schema still enables it for an ordinary production commit.
    let table = table.copy_with_options(HashMap::from([("write-only".into(), "true".into())]));
    let ids = vec![first_id, first_id + 1];
    let blobs = ids.iter().copied().map(payload).collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(ids)) as ArrayRef),
        ("payload", Arc::new(LargeBinaryArray::from_iter(blobs))),
        ("region", Arc::new(StringArray::from(vec!["north/west"; 2]))),
    ])
    .unwrap();
    let mut writer = TableWrite::new(&table, "fixture".into()).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let files = writer.prepare_commit().await.unwrap();
    TableCommit::new(table, "fixture".into())
        .commit(files)
        .await
        .unwrap();
}

async fn fs_fixture(
    dedicated_vector: bool,
    deletion_vectors: bool,
) -> (tempfile::TempDir, FileSystemCatalog, Table) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = open_catalog(&dir);
    let identifier = crate::catalog::Identifier::new("db", "records");
    catalog
        .create_database("db", false, HashMap::new())
        .await
        .unwrap();
    catalog
        .create_table(
            &identifier,
            fixture_schema(dedicated_vector, deletion_vectors),
            false,
        )
        .await
        .unwrap();
    let table = catalog.get_table(&identifier).await.unwrap();
    append(&table, 10).await;
    append(&table, 12).await;
    (dir, catalog, table)
}

fn open_catalog(dir: &tempfile::TempDir) -> FileSystemCatalog {
    let mut options = crate::Options::new();
    options.set(CatalogOptions::WAREHOUSE, dir.path().to_str().unwrap());
    FileSystemCatalog::new(options).unwrap()
}

fn round_trip<T>(value: &T) -> T
where
    T: Serialize + DeserializeOwned,
{
    serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}

fn feature_batch(spec: &BackfillSpec, first: i64, count: i64, bias: i32) -> RecordBatch {
    let schema = spec.input_schema().unwrap();
    let ArrowType::FixedSizeList(item, len) = schema.field(0).data_type() else {
        panic!("expected a vector field");
    };
    let ArrowType::Struct(children) = schema.field(1).data_type() else {
        panic!("expected a struct field");
    };
    let codes = (first..first + count)
        .map(|id| id as i32 + bias)
        .collect::<Vec<_>>();
    let embeddings = Arc::new(Float32Array::from_iter_values(
        codes
            .iter()
            .flat_map(|&code| [code as f32, code as f32 + 0.5]),
    ));
    let notes = codes
        .iter()
        .map(|code| format!("note-{code}"))
        .collect::<Vec<_>>();
    let labels = codes
        .iter()
        .map(|code| format!("label-{code}"))
        .collect::<Vec<_>>();
    let features = vec![
        Arc::new(FixedSizeListArray::new(
            item.clone(),
            *len,
            embeddings,
            None,
        )) as ArrayRef,
        Arc::new(StructArray::new(
            children.clone(),
            vec![
                Arc::new(Int32Array::from(codes)),
                Arc::new(StringArray::from(notes)),
            ],
            None,
        )),
        Arc::new(StringArray::from(labels)),
    ];
    RecordBatch::try_new(schema, features).unwrap()
}

async fn write_unit(
    table: &Table,
    spec: &BackfillSpec,
    unit: &BackfillUnit,
    attempt: &str,
    bias: i32,
) -> BackfillResult {
    let batch = feature_batch(spec, unit.first_row_id, unit.row_count, bias);
    // One input record per batch exercises accumulation without file rolling.
    let batches = stream::iter((0..batch.num_rows()).map(|row| Ok(batch.slice(row, 1))));
    write_backfill_unit(table, spec, unit, attempt, batches)
        .await
        .unwrap()
}

async fn stage(table: &Table, plan: &BackfillPlan) -> Vec<BackfillResult> {
    futures::future::join_all(
        plan.units()
            .iter()
            .map(|unit| write_unit(table, plan.spec(), unit, "attempt-0", 100)),
    )
    .await
}

type FileDigests = BTreeMap<String, (u64, [u8; 32])>;

async fn file_digests(table: &Table) -> FileDigests {
    let io = table.file_io();
    let mut files = FileDigests::new();
    for status in io.list_status_recursive(table.location()).await.unwrap() {
        if status.is_dir {
            continue;
        }
        let bytes = io.new_input(&status.path).unwrap().read().await.unwrap();
        assert_eq!(status.size, bytes.len() as u64);
        files.insert(status.path, (status.size, Sha256::digest(&bytes).into()));
    }
    files
}

fn assert_files_unchanged(before: &FileDigests, after: &FileDigests) {
    for (path, digest) in before {
        assert_eq!(after.get(path), Some(digest), "{path}");
    }
}

fn assert_data_files_unchanged(before: &FileDigests, after: &FileDigests) {
    for (path, digest) in before.iter().filter(|(path, _)| path.contains("/bucket-")) {
        assert_eq!(after.get(path), Some(digest), "{path}");
    }
}

fn staged_paths(table: &Table, results: &[BackfillResult]) -> HashSet<String> {
    results
        .iter()
        .flat_map(|result| {
            let unit = result.unit();
            let bucket = table
                .data_file_bucket_path(&unit.partition, unit.bucket)
                .unwrap();
            result
                .files()
                .iter()
                .map(move |file| format!("{bucket}/{}", file.file_name))
        })
        .collect()
}

async fn assert_partial_parquet(table: &Table, results: &[BackfillResult]) {
    for result in results {
        let unit = result.unit();
        let bucket = table
            .data_file_bucket_path(&unit.partition, unit.bucket)
            .unwrap();
        for file in result.files() {
            let path = format!("{bucket}/{}", file.file_name);
            let input = table.file_io().new_input(&path).unwrap();
            let footer =
                ParquetRecordBatchReaderBuilder::try_new(input.read().await.unwrap()).unwrap();
            let columns = footer
                .schema()
                .fields()
                .iter()
                .map(|field| field.name())
                .collect::<Vec<_>>();
            assert_eq!(
                columns,
                file.write_cols.as_ref().unwrap().iter().collect::<Vec<_>>()
            );
            assert_eq!(footer.metadata().file_metadata().num_rows(), unit.row_count);
        }
    }
}

async fn read(table: &Table, projection: &[&str]) -> Vec<RecordBatch> {
    let mut read = table.new_read_builder();
    read.with_projection(projection).unwrap();
    let plan = read.new_scan().plan().await.unwrap();
    read.new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

fn column<'a, A: Array + 'static>(batch: &'a RecordBatch, name: &str) -> &'a A {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<A>()
        .unwrap()
}

async fn verify_rows(table: &Table, expected_ids: &[i64]) {
    let projection = [
        "_ROW_ID",
        "id",
        "region",
        "payload",
        "embedding",
        "detail",
        "label",
    ];
    let mut ids = Vec::new();
    for batch in read(table, &projection).await {
        let row_ids = column::<Int64Array>(&batch, "_ROW_ID");
        let old = column::<Int32Array>(&batch, "id");
        let region = column::<StringArray>(&batch, "region");
        let blobs = column::<LargeBinaryArray>(&batch, "payload");
        let vector = column::<FixedSizeListArray>(&batch, "embedding");
        let detail = column::<StructArray>(&batch, "detail");
        let codes = detail
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let notes = detail
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let labels = column::<StringArray>(&batch, "label");
        for row in 0..batch.num_rows() {
            let id = row_ids.value(row);
            ids.push(id);
            assert_eq!(old.value(row), id as i32 + 10);
            assert_eq!(region.value(row), "north/west");
            match payload(old.value(row)) {
                Some(bytes) => assert_eq!(blobs.value(row), bytes),
                None => assert!(blobs.is_null(row)),
            }
            let code = id as i32 + 100;
            let vector_value = vector.value(row);
            let floats = vector_value
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            assert_eq!(floats.values().as_ref(), &[code as f32, code as f32 + 0.5]);
            assert_eq!(codes.value(row), code);
            assert_eq!(notes.value(row), format!("note-{code}"));
            assert_eq!(labels.value(row), format!("label-{code}"));
        }
    }
    ids.sort_unstable();
    assert_eq!(ids, expected_ids);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_workers_add_columns_without_rewriting_data_or_blob() {
    // Run both Parquet layouts, including the dedicated vector file with
    // complete-range row IDs even when configured file sizes force rolling.
    for dedicated in [false, true] {
        let (dir, catalog, table) = fs_fixture(dedicated, false).await;
        let before = file_digests(&table).await;
        assert!(before.keys().any(|path| path.ends_with(".blob")));
        let manager = table.snapshot_manager();
        let baseline = manager.get_snapshot(2).await.unwrap();
        let before_entries = read_snapshot_entries(&manager, &baseline, None)
            .await
            .unwrap();
        let plan = round_trip(&plan_backfill(&table, 2, 0, columns()).await.unwrap());
        assert_eq!(
            plan.units()
                .iter()
                .map(|unit| (unit.first_row_id, unit.row_count))
                .collect::<Vec<_>>(),
            [(0, 2), (2, 2)]
        );
        let spec = round_trip(plan.spec());
        let [unit_0, unit_1] = plan.units() else {
            unreachable!()
        };
        let worker_0 = open_catalog(&dir)
            .get_table(table.identifier())
            .await
            .unwrap();
        let worker_1 = open_catalog(&dir)
            .get_table(table.identifier())
            .await
            .unwrap();
        let (winner, second, loser) = tokio::join!(
            write_unit(&worker_0, &spec, unit_0, "attempt-0", 100),
            write_unit(&worker_1, &spec, unit_1, "attempt-0", 100),
            write_unit(&worker_1, &spec, unit_0, "attempt-1", 900),
        );
        let winners = round_trip(&vec![second, winner]);
        assert_eq!(winners[0].files().len(), if dedicated { 2 } else { 1 });
        assert_partial_parquet(&table, &winners).await;
        let winning_paths = staged_paths(&table, &winners);
        let losing_paths = staged_paths(&table, &[loser]);
        assert!(winning_paths.is_disjoint(&losing_paths));

        let staged = file_digests(&table).await;
        assert_files_unchanged(&before, &staged);
        assert_eq!(
            staged
                .keys()
                .filter(|path| !before.contains_key(*path))
                .cloned()
                .collect::<HashSet<_>>(),
            winning_paths.union(&losing_paths).cloned().collect()
        );
        // The complete listing difference above comprises only staged data.
        // This separately confirms the catalog still exposes only the old schema.
        assert_eq!(
            catalog
                .get_table(table.identifier())
                .await
                .unwrap()
                .schema()
                .id(),
            0
        );
        assert_eq!(manager.list_all_ids().await.unwrap(), [1, 2]);

        let id = commit_backfill(&table, &plan, &winners).await.unwrap();
        assert_eq!(id, 3);
        let written = manager.get_snapshot(id).await.unwrap();
        assert_eq!(written.schema_id(), 1);
        assert_eq!(written.next_row_id(), baseline.next_row_id());
        assert_eq!(manager.list_all_ids().await.unwrap(), [1, 2, 3]);
        let after = file_digests(&table).await;
        assert_data_files_unchanged(&staged, &after);
        let active_entries = read_snapshot_entries(&manager, &written, None)
            .await
            .unwrap();
        for old in before_entries {
            assert!(active_entries.contains(&old));
        }
        let active_paths = active_entries
            .iter()
            .map(|entry| {
                let bucket = table
                    .data_file_bucket_path(entry.partition(), entry.bucket())
                    .unwrap();
                format!("{bucket}/{}", entry.file().file_name)
            })
            .collect::<HashSet<_>>();
        assert!(winning_paths.is_subset(&active_paths));
        assert!(losing_paths.is_disjoint(&active_paths));

        let reloaded = catalog.get_table(table.identifier()).await.unwrap();
        verify_rows(&reloaded, &[0, 1, 2, 3]).await;
        let old = reloaded
            .copy_with_resolved_snapshot(&baseline)
            .await
            .unwrap();
        assert_eq!(old.schema().id(), 0);
        assert_eq!(
            read(&old, &["id", "payload"])
                .await
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            4
        );

        let mut reversed: Vec<BackfillResult> = round_trip(&winners);
        reversed.reverse();
        assert_eq!(
            commit_backfill(&reloaded, &plan, &reversed).await.unwrap(),
            3
        );
        assert_eq!(file_digests(&table).await, after);
    }
}

#[tokio::test]
async fn rejects_invalid_batches_plans_and_receipts_without_publication() {
    let (_dir, _catalog, table) = fs_fixture(false, false).await;
    let before = file_digests(&table).await;
    let plan = plan_backfill(&table, 2, 0, columns()).await.unwrap();
    let spec = plan.spec();
    let unit = &plan.units()[0];
    let batch = feature_batch(spec, 0, 2, 100);
    let wrong_schema = batch.project(&[1, 2, 0]).unwrap();
    for (batches, message) in [
        (vec![batch.slice(0, 1)], "expected 2 rows, received 1"),
        (vec![batch.clone(), batch], "exceeds the unit row count"),
        (vec![wrong_schema], "schema must exactly match"),
    ] {
        let error = write_backfill_unit(
            &table,
            spec,
            unit,
            "invalid-batch",
            stream::iter(batches.into_iter().map(Ok)),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
    assert_eq!(file_digests(&table).await, before);

    for names in [vec!["id"], vec!["repeated", "repeated"]] {
        let requested = names
            .into_iter()
            .map(|name| BackfillColumn {
                name: name.into(),
                data_type: int(),
            })
            .collect();
        let error = plan_backfill(&table, 2, 0, requested).await.unwrap_err();
        assert!(matches!(error, Error::ColumnAlreadyExist { .. }), "{error}");
    }
    let blob = BackfillColumn {
        name: "new_blob".into(),
        data_type: DataType::Blob(BlobType::new()),
    };
    let error = plan_backfill(&table, 2, 0, vec![blob]).await.unwrap_err();
    assert!(
        error.to_string().contains("does not support new Blob"),
        "{error}"
    );
    assert_eq!(file_digests(&table).await, before);

    let winners = stage(&table, &plan).await;
    let staged = file_digests(&table).await;
    for invalid in [&winners[..1], &[winners[0].clone(), winners[0].clone()]] {
        let error = commit_backfill(&table, &plan, invalid).await.unwrap_err();
        assert!(
            error.to_string().contains("every planned work unit"),
            "{error}"
        );
    }
    let mut partial_plan = plan.clone();
    partial_plan.units.truncate(1);
    let error = commit_backfill(&table, &partial_plan, &winners[..1])
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not cover the pinned snapshot"),
        "{error}"
    );

    let mut forged = winners.clone();
    forged[0].files[0].row_count -= 1;
    let error = commit_backfill(&table, &plan, &forged).await.unwrap_err();
    assert!(error.to_string().contains("data file metadata"), "{error}");

    let mut wrong_size = winners.clone();
    wrong_size[0].files[0].file_size -= 1;
    let error = commit_backfill(&table, &plan, &wrong_size)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("file size mismatch"), "{error}");
    assert_eq!(file_digests(&table).await, staged);
}

#[tokio::test]
async fn rejects_primary_key_and_non_data_evolution_tables() {
    let io = FileIOBuilder::new("memory").build().unwrap();
    let append = Schema::builder().column("id", int()).build().unwrap();
    let pk = Schema::builder()
        .column("id", int())
        .primary_key(["id"])
        .option("bucket", "1")
        .build()
        .unwrap();
    for (schema, expected_error) in [
        (
            TableSchema::new(0, &append),
            "Data Evolution and row tracking",
        ),
        (
            TableSchema::new(0, &pk),
            "does not support primary-key tables",
        ),
    ] {
        let table = Table::new(
            io.clone(),
            crate::catalog::Identifier::new("db", "bad_table"),
            "memory:/bad_table".into(),
            schema,
            None,
        );
        let error = plan_backfill(&table, 1, 0, columns()).await.unwrap_err();
        assert!(
            matches!(&error, Error::Unsupported { message } if message.contains(expected_error)),
            "{error}"
        );
    }
}

#[tokio::test]
async fn stale_snapshot_and_ddl_are_rejected_without_writing_metadata() {
    for ddl in [false, true] {
        let (_dir, catalog, table) = fs_fixture(false, false).await;
        let plan = plan_backfill(&table, 2, 0, columns()).await.unwrap();
        let winners = stage(&table, &plan).await;
        if ddl {
            catalog
                .alter_table(
                    table.identifier(),
                    vec![SchemaChange::add_column("other".into(), int())],
                    false,
                )
                .await
                .unwrap();
        } else {
            append(&table, 14).await;
        }
        let before = file_digests(&table).await;
        let error = commit_backfill(&table, &plan, &winners).await.unwrap_err();
        assert!(error.to_string().contains("Stale backfill"), "{error}");
        assert_eq!(file_digests(&table).await, before);
    }
}

#[tokio::test]
async fn physical_row_counts_include_deleted_positions_without_resurrecting_rows() {
    let (_dir, catalog, table) = fs_fixture(false, true).await;
    let mut delete = crate::DataEvolutionDeleteWriter::new(&table).unwrap();
    delete.add_row_ids([1]).unwrap();
    let messages = delete.prepare_commit().await.unwrap();
    let write_only = table.copy_with_options(HashMap::from([("write-only".into(), "true".into())]));
    TableCommit::new(write_only, "delete".into())
        .commit(messages)
        .await
        .unwrap();
    let head = latest_snapshot(&table).await.unwrap();
    let plan = plan_backfill(&table, head.id(), 0, columns())
        .await
        .unwrap();
    assert_eq!(
        plan.units().iter().map(|unit| unit.row_count).sum::<i64>(),
        4
    );
    let winners = stage(&table, &plan).await;
    commit_backfill(&table, &plan, &winners).await.unwrap();
    let table = catalog.get_table(table.identifier()).await.unwrap();
    verify_rows(&table, &[0, 2, 3]).await;
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Fault {
    None,
    StopBeforeSnapshot,
    LoseSnapshotAck,
    LoseSnapshotRace,
    LoseSchemaRace,
}

#[derive(Debug)]
struct FaultProvider {
    operator: Operator,
    fault: AtomicU8,
    fail_snapshot_read: AtomicBool,
    reject_bucket_directory: AtomicBool,
}

impl FaultProvider {
    async fn publish(&self, key: &str, bytes: Bytes) -> Result<bool> {
        match self
            .operator
            .write_with(key, bytes)
            .if_not_exists(true)
            .await
        {
            Ok(_) => Ok(true),
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::AlreadyExists | ErrorKind::ConditionNotMatch
                ) =>
            {
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }
}

#[async_trait::async_trait]
impl FileIOProvider for FaultProvider {
    async fn create(&self, path: &str) -> Result<(Operator, String)> {
        let key = path.strip_prefix("memory:/").expect("test provider URI");
        if key.ends_with("/bucket-0/") && self.reject_bucket_directory.load(Ordering::SeqCst) {
            return Err(invalid("workers must not write bucket directory markers"));
        }
        if key.ends_with("/snapshot-3") && self.fail_snapshot_read.swap(false, Ordering::SeqCst) {
            return Err(invalid("injected successor read failure"));
        }
        Ok((self.operator.clone(), key.to_owned()))
    }

    async fn write_atomic_if_not_exists(&self, path: &str, bytes: Bytes) -> Result<Option<bool>> {
        let key = path.strip_prefix("memory:/").unwrap();
        if key.ends_with("/schema-1")
            && self
                .fault
                .compare_exchange(
                    Fault::LoseSchemaRace as u8,
                    Fault::None as u8,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
        {
            // A concurrent DDL for precisely the same fields still has no
            // receipt proving it owns this backfill's winners.
            let mut rival: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            rival.as_object_mut().unwrap().remove(SCHEMA_RECEIPT);
            assert!(
                self.publish(key, serde_json::to_vec(&rival).unwrap().into())
                    .await?
            );
            return self.publish(key, bytes).await.map(Some);
        }
        if !key.ends_with("/snapshot-3") {
            return Ok(None);
        }
        let fault = self.fault.swap(Fault::None as u8, Ordering::SeqCst);
        if fault == Fault::StopBeforeSnapshot as u8 {
            return Err(invalid("injected failure before snapshot CAS"));
        }
        if fault == Fault::LoseSnapshotRace as u8 {
            let old = self
                .operator
                .read("test/snapshot/snapshot-2")
                .await?
                .to_bytes();
            let mut rival: serde_json::Value = serde_json::from_slice(&old).unwrap();
            // Publish a different successor with the new schema and unchanged
            // data, as a writer using the latest schema can do in this window.
            rival["id"] = serde_json::json!(3);
            rival["schemaId"] = serde_json::json!(1);
            rival["commitUser"] = serde_json::json!("rival");
            rival["uuid"] = serde_json::json!(Uuid::new_v4().to_string());
            assert!(
                self.publish(key, serde_json::to_vec(&rival).unwrap().into())
                    .await?
            );
            assert!(!self.publish(key, bytes).await?);
            return Ok(Some(false));
        }

        let published = self.publish(key, bytes).await?;
        if fault == Fault::LoseSnapshotAck as u8 {
            assert!(published);
            self.fail_snapshot_read.store(true, Ordering::SeqCst);
            return Err(invalid("injected lost snapshot acknowledgement"));
        }
        Ok(Some(published))
    }
}

async fn fault_fixture(
    fault: Fault,
) -> (Arc<FaultProvider>, Table, BackfillPlan, Vec<BackfillResult>) {
    let operator = Operator::from_config(opendal::services::MemoryConfig::default()).unwrap();
    let provider = Arc::new(FaultProvider {
        operator,
        fault: AtomicU8::new(Fault::None as u8),
        fail_snapshot_read: AtomicBool::new(false),
        reject_bucket_directory: AtomicBool::new(false),
    });
    let io = FileIOBuilder::new("application-storage")
        .with_provider(provider.clone())
        .build()
        .unwrap();
    let table = Table::from_resolved_schema(
        io,
        crate::catalog::Identifier::new("db", "test"),
        "memory:/test".into(),
        TableSchema::new(0, &fixture_schema(false, false)),
        DEFAULT_MAIN_BRANCH,
    )
    .unwrap();
    table
        .file_io()
        .new_output(&schema_manager(&table).schema_path(0))
        .unwrap()
        .write(serde_json::to_vec(table.schema()).unwrap().into())
        .await
        .unwrap();
    append(&table, 10).await;
    append(&table, 12).await;
    let plan = plan_backfill(&table, 2, 0, columns()).await.unwrap();
    provider
        .reject_bucket_directory
        .store(true, Ordering::SeqCst);
    let winners = stage(&table, &plan).await;
    provider
        .reject_bucket_directory
        .store(false, Ordering::SeqCst);
    provider.fault.store(fault as u8, Ordering::SeqCst);
    (provider, table, plan, winners)
}

async fn table_at_latest_schema(table: &Table) -> Table {
    let schema = schema_manager(table).latest().await.unwrap().unwrap();
    table
        .copy_with_resolved_schema(schema.as_ref().clone(), DEFAULT_MAIN_BRANCH)
        .unwrap()
}

async fn assert_new_columns_null(table: &Table) {
    let batches = read(table, &["id", "embedding", "detail", "label"]).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    for batch in batches {
        for name in ["embedding", "detail", "label"] {
            assert_eq!(
                batch.column_by_name(name).unwrap().null_count(),
                batch.num_rows(),
                "{name}"
            );
        }
    }
}

#[tokio::test]
async fn schema_only_publication_resumes_only_with_the_original_winners() {
    let (_provider, table, plan, winners) = fault_fixture(Fault::StopBeforeSnapshot).await;
    let before = file_digests(&table).await;
    let loser = write_unit(&table, plan.spec(), &plan.units()[0], "attempt-1", 555).await;
    let error = commit_backfill(&table, &plan, &winners).await.unwrap_err();
    assert!(
        error.to_string().contains("outcome may be unknown"),
        "{error}"
    );
    let snapshot = latest_snapshot(&table).await.unwrap();
    assert_eq!((snapshot.id(), snapshot.schema_id()), (2, 0));
    let current = table_at_latest_schema(&table).await;
    assert_eq!(current.schema().id(), 1);
    assert_new_columns_null(&current).await;
    assert_eq!(
        current
            .copy_with_resolved_snapshot(&snapshot)
            .await
            .unwrap()
            .schema()
            .id(),
        0
    );

    let mut different = winners.clone();
    different[0] = loser;
    let error = commit_backfill(&current, &plan, &different)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Stale backfill"), "{error}");
    let staged = file_digests(&table).await;
    let schema_path = schema_manager(&table).schema_path(1);
    assert_eq!(
        commit_backfill(&current, &round_trip(&plan), &round_trip(&winners))
            .await
            .unwrap(),
        3
    );
    let after = file_digests(&table).await;
    assert_eq!(staged[&schema_path], after[&schema_path]);
    assert_data_files_unchanged(&before, &after);
    verify_rows(&current, &[0, 1, 2, 3]).await;
}

#[tokio::test]
async fn a_lost_snapshot_cas_leaves_schema_and_no_published_backfill_files() {
    let (_provider, table, plan, winners) = fault_fixture(Fault::LoseSnapshotRace).await;
    let before = file_digests(&table).await;
    let error = commit_backfill(&table, &plan, &winners).await.unwrap_err();
    assert!(
        error.to_string().contains("successor snapshot is occupied"),
        "{error}"
    );
    let latest = latest_snapshot(&table).await.unwrap();
    assert_eq!(
        (latest.id(), latest.schema_id(), latest.commit_user()),
        (3, 1, "rival")
    );
    let current = table_at_latest_schema(&table).await;
    assert_new_columns_null(&current).await;
    let active = read_snapshot_entries(&table.snapshot_manager(), &latest, None)
        .await
        .unwrap();
    assert!(winners
        .iter()
        .flat_map(BackfillResult::files)
        .all(|file| !active
            .iter()
            .any(|entry| entry.file().file_name == file.file_name)));
    let after = file_digests(&table).await;
    assert_files_unchanged(&before, &after);
    assert!(commit_backfill(&table, &plan, &winners).await.is_err());
    assert_eq!(file_digests(&table).await, after);
}

#[tokio::test]
async fn recovering_an_unknown_success_uses_the_published_receipt() {
    let (_provider, table, plan, winners) = fault_fixture(Fault::LoseSnapshotAck).await;
    let error = commit_backfill(&table, &plan, &winners).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("publication could not be verified"),
        "{error}"
    );
    let before = file_digests(&table).await;
    assert_eq!(
        commit_backfill(&table, &round_trip(&plan), &round_trip(&winners))
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        table.snapshot_manager().list_all_ids().await.unwrap(),
        [1, 2, 3]
    );
    assert_eq!(file_digests(&table).await, before);
    verify_rows(&table_at_latest_schema(&table).await, &[0, 1, 2, 3]).await;
}

#[tokio::test]
async fn concurrent_schema_create_is_never_overwritten_or_adopted() {
    let (_provider, table, plan, winners) = fault_fixture(Fault::LoseSchemaRace).await;
    let error = commit_backfill(&table, &plan, &winners).await.unwrap_err();
    assert!(
        error.to_string().contains("latest schema has changed"),
        "{error}"
    );
    let schema_path = schema_manager(&table).schema_path(1);
    let bytes = table
        .file_io()
        .new_input(&schema_path)
        .unwrap()
        .read()
        .await
        .unwrap();
    let raw: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(raw.get(SCHEMA_RECEIPT).is_none());
    assert_eq!(latest_snapshot(&table).await.unwrap().id(), 2);
    let after = file_digests(&table).await;
    assert!(commit_backfill(&table, &plan, &winners).await.is_err());
    assert_eq!(file_digests(&table).await, after);
}
