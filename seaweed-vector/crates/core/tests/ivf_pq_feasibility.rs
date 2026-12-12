//! How Lance 10 IVF_PQ behaves where the IVF_PQ design depends on it
//! (`seaweed-vector/docs/ivf-pq.md`, phase 0). Each test pins one behavior,
//! so a Lance upgrade that changes it fails here.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::types::Float32Type;
use arrow_array::{
    Array, FixedSizeListArray, Float32Array, RecordBatch, RecordBatchIterator, StringArray,
    UInt32Array,
};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::cleanup::{CleanupPolicy, cleanup_old_versions};
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::pb::VectorIndexDetails;
use lance_index::pb::vector_index_details::Compression;
use lance_linalg::distance::DistanceType;
use lance_table::format::IndexMetadata;
use prost::Message;
use tempfile::TempDir;
use uuid::Uuid;
use weed_vector_core::coverage::coverage;
use weed_vector_core::index::{INDEX_NAME, probes_for};

const DIM: usize = 32;
const ROWS: usize = 4096;
const CENTRES: u64 = 16;
const PARTITIONS: usize = 16;
/// Eight dimensions per sub-vector, the design's default.
const SUB_VECTORS: usize = DIM / 8;
const K: usize = 10;

/// splitmix64: deterministic and dependency-free.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// A float in [-1, 1) drawn from `seed`.
fn unit(seed: u64) -> f32 {
    (mix(seed) >> 40) as f32 / (1u64 << 23) as f32 - 1.0
}

/// Row `i`'s vector: one of `CENTRES` shared centres plus noise, so the IVF
/// partitions have structure to find.
fn vector(i: usize) -> Vec<f32> {
    let centre = mix(i as u64) % CENTRES;
    (0..DIM)
        .map(|d| unit(centre * 1_000 + d as u64) + 0.1 * unit((i * DIM + d) as u64 ^ 0x5eed))
        .collect()
}

/// Rows are spread over 100 buckets by hash, so a bucket filter is scattered
/// across partitions rather than lined up with one.
fn bucket(i: usize) -> u32 {
    (mix(i as u64 ^ 0xb0c4) % 100) as u32
}

fn schema(metric: DistanceType) -> Arc<Schema> {
    let name = match metric {
        DistanceType::Cosine => "COSINE",
        DistanceType::Dot => "DOT_PRODUCT",
        _ => "L2",
    };
    let vector = Field::new(
        "vector",
        DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, true)),
            DIM as i32,
        ),
        false,
    )
    .with_metadata([("distance_metric".to_string(), name.to_string())].into());
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        vector,
        Field::new("bucket", DataType::UInt32, false),
    ]))
}

/// Rows `keys` named `k{key}`, with vectors from `make`.
fn batch(
    metric: DistanceType,
    keys: std::ops::Range<usize>,
    make: impl Fn(usize) -> Vec<f32>,
) -> RecordBatch {
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        keys.clone()
            .map(|i| Some(make(i).into_iter().map(Some).collect::<Vec<_>>())),
        DIM as i32,
    );
    RecordBatch::try_new(
        schema(metric),
        vec![
            Arc::new(StringArray::from_iter_values(
                keys.clone().map(|i| format!("k{i}")),
            )),
            Arc::new(vectors),
            Arc::new(UInt32Array::from_iter_values(keys.map(bucket))),
        ],
    )
    .unwrap()
}

async fn write_with(
    dir: &TempDir,
    metric: DistanceType,
    rows: usize,
    make: impl Fn(usize) -> Vec<f32>,
) -> Dataset {
    let reader = RecordBatchIterator::new(vec![Ok(batch(metric, 0..rows, make))], schema(metric));
    Dataset::write(reader, dir.path().to_str().unwrap(), None)
        .await
        .unwrap()
}

async fn write(dir: &TempDir, metric: DistanceType) -> Dataset {
    write_with(dir, metric, ROWS, vector).await
}

async fn append_with(
    dataset: &mut Dataset,
    metric: DistanceType,
    keys: std::ops::Range<usize>,
    make: impl Fn(usize) -> Vec<f32>,
) {
    let reader = RecordBatchIterator::new(vec![Ok(batch(metric, keys, make))], schema(metric));
    dataset.append(reader, None).await.unwrap();
}

fn pq(metric: DistanceType) -> VectorIndexParams {
    VectorIndexParams::ivf_pq(PARTITIONS, 8, SUB_VECTORS, metric, 50)
}

fn flat(metric: DistanceType) -> VectorIndexParams {
    VectorIndexParams::ivf_flat(PARTITIONS, metric)
}

async fn build(
    dataset: &mut Dataset,
    params: &VectorIndexParams,
    replace: bool,
) -> lance::Result<IndexMetadata> {
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some(INDEX_NAME.to_string()),
            params,
            replace,
        )
        .await
}

async fn append_delta(dataset: &mut Dataset) -> lance::Result<()> {
    let mut options = OptimizeOptions::append();
    options.index_names = Some(vec![INDEX_NAME.to_string()]);
    dataset.optimize_indices(&options).await
}

async fn segments(dataset: &Dataset) -> Vec<IndexMetadata> {
    dataset
        .load_indices_by_name(INDEX_NAME)
        .await
        .unwrap()
        .into_iter()
        .collect()
}

/// The compression a segment's manifest entry records, read from
/// `index_details` without opening the index.
#[derive(Debug, PartialEq, Eq)]
enum Kind {
    Flat,
    Pq { num_bits: u32, num_sub_vectors: u32 },
    Other,
}

fn kind(segment: &IndexMetadata) -> Kind {
    let details = segment.index_details.as_ref().expect("index_details");
    let details = VectorIndexDetails::decode(details.value.as_slice()).expect("vector details");
    match details.compression {
        None | Some(Compression::Flat(_)) => Kind::Flat,
        Some(Compression::Pq(pq)) => Kind::Pq {
            num_bits: pq.num_bits,
            num_sub_vectors: pq.num_sub_vectors,
        },
        Some(_) => Kind::Other,
    }
}

#[derive(Clone, Copy)]
struct Search<'a> {
    k: usize,
    refine: Option<u32>,
    filter: Option<&'a str>,
    prefilter: bool,
    probes: Option<(usize, usize)>,
    use_index: bool,
    /// Set on every search, as the engine does: a scan that skips the index
    /// otherwise falls back to L2.
    metric: DistanceType,
}

const ALL_PROBES: Search<'static> = Search {
    k: K,
    refine: None,
    filter: None,
    prefilter: true,
    probes: Some((PARTITIONS, PARTITIONS)),
    use_index: true,
    metric: DistanceType::L2,
};

async fn search(dataset: &Dataset, query: &[f32], s: Search<'_>) -> Vec<(String, f32)> {
    let query = Float32Array::from(query.to_vec());
    let mut scan = dataset.scan();
    scan.project(&["key"]).unwrap();
    scan.nearest("vector", &query, s.k).unwrap();
    if let Some(factor) = s.refine {
        scan.refine(factor);
    }
    if let Some((min, max)) = s.probes {
        scan.minimum_nprobes(min);
        scan.maximum_nprobes(max);
    }
    if let Some(filter) = s.filter {
        scan.filter(filter).unwrap();
        scan.prefilter(s.prefilter);
    }
    scan.use_index(s.use_index);
    scan.distance_metric(s.metric);
    let batch = scan.try_into_batch().await.unwrap();
    let keys = batch["key"].as_any().downcast_ref::<StringArray>().unwrap();
    let distances = batch["_distance"]
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    (0..batch.num_rows())
        .map(|i| (keys.value(i).to_string(), distances.value(i)))
        .collect()
}

/// Every row's exact distance to `query`, from a scan that skips the index.
async fn exact(dataset: &Dataset, query: &[f32], metric: DistanceType) -> HashMap<String, f32> {
    let rows = dataset.count_rows(None).await.unwrap();
    search(
        dataset,
        query,
        Search {
            k: rows,
            use_index: false,
            probes: None,
            metric,
            ..ALL_PROBES
        },
    )
    .await
    .into_iter()
    .collect()
}

fn keys(hits: &[(String, f32)]) -> HashSet<String> {
    hits.iter().map(|(k, _)| k.clone()).collect()
}

fn close(a: f32, b: f32) -> bool {
    (a - b).abs() <= 1e-4 * b.abs().max(1.0)
}

#[tokio::test]
async fn sub_vectors_must_divide_the_dimension() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    let uneven = VectorIndexParams::ivf_pq(PARTITIONS, 8, 5, DistanceType::L2, 50);
    assert!(build(&mut dataset, &uneven, false).await.is_err());
    build(&mut dataset, &pq(DistanceType::L2), false)
        .await
        .unwrap();
}

#[tokio::test]
async fn index_details_name_the_type_without_opening_the_index() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    build(&mut dataset, &flat(DistanceType::L2), false)
        .await
        .unwrap();
    assert_eq!(kind(&segments(&dataset).await[0]), Kind::Flat);
    build(&mut dataset, &pq(DistanceType::L2), true)
        .await
        .unwrap();
    assert_eq!(
        kind(&segments(&dataset).await[0]),
        Kind::Pq {
            num_bits: 8,
            num_sub_vectors: SUB_VECTORS as u32
        }
    );
}

#[tokio::test]
async fn refine_returns_true_distances() {
    for metric in [DistanceType::L2, DistanceType::Cosine, DistanceType::Dot] {
        let dir = TempDir::new().unwrap();
        let mut dataset = write(&dir, metric).await;
        build(&mut dataset, &pq(metric), false).await.unwrap();
        let query = vector(ROWS + 7);
        let truth = exact(&dataset, &query, metric).await;
        let probes = Search {
            metric,
            ..ALL_PROBES
        };

        let refined = search(
            &dataset,
            &query,
            Search {
                refine: Some(1),
                ..probes
            },
        )
        .await;
        assert_eq!(refined.len(), K);
        for (key, distance) in &refined {
            assert!(
                close(*distance, truth[key]),
                "{metric:?} {key}: {distance} vs {}",
                truth[key]
            );
        }

        let compressed = search(&dataset, &query, probes).await;
        assert!(
            compressed.iter().any(|(key, d)| !close(*d, truth[key])),
            "{metric:?}: PQ distances without refine should be approximate"
        );
    }
}

#[tokio::test]
async fn a_delta_reuses_the_trained_model() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    build(&mut dataset, &pq(DistanceType::L2), false)
        .await
        .unwrap();
    // Copies of the first 64 rows under new keys, in a fragment the index
    // has not seen.
    append_with(&mut dataset, DistanceType::L2, ROWS..ROWS + 64, |i| {
        vector(i - ROWS)
    })
    .await;
    append_delta(&mut dataset).await.unwrap();
    let deltas = segments(&dataset).await;
    assert_eq!(deltas.len(), 2);
    assert_eq!(kind(&deltas[0]), kind(&deltas[1]));

    // A copy and its original share the centroid and the codebook only if
    // the delta reused the model, so their compressed distances match.
    for original in [0, 17, 63] {
        let copy = format!("k{}", ROWS + original);
        let original_key = format!("k{original}");
        let hits: HashMap<String, f32> = search(
            &dataset,
            &vector(original),
            Search {
                k: 64,
                ..ALL_PROBES
            },
        )
        .await
        .into_iter()
        .collect();
        assert_eq!(hits.get(&copy), hits.get(&original_key), "{original}");
        assert!(hits.contains_key(&copy), "{original}");
    }
}

#[tokio::test]
async fn compaction_keeps_a_pq_index_covering() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write_with(&dir, DistanceType::L2, 1024, vector).await;
    for part in 1..4 {
        append_with(
            &mut dataset,
            DistanceType::L2,
            part * 1024..(part + 1) * 1024,
            vector,
        )
        .await;
    }
    build(&mut dataset, &pq(DistanceType::L2), false)
        .await
        .unwrap();
    dataset.delete("key = 'k0'").await.unwrap();
    assert_eq!(dataset.get_fragments().len(), 4);

    let options = CompactionOptions {
        target_rows_per_fragment: ROWS * 2,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.0,
        ..Default::default()
    };
    compact_files(&mut dataset, options, None).await.unwrap();
    dataset.checkout_latest().await.unwrap();
    assert_eq!(dataset.get_fragments().len(), 1);

    let cov = &coverage(&dataset, "vector").await.unwrap()[0];
    assert!(cov.coverage_known, "{cov:?}");
    assert!(cov.unindexed_fragments.is_empty(), "{cov:?}");
    assert_eq!(kind(&segments(&dataset).await[0]), kind_pq());
    for row in [1, 1500, 4095] {
        let hits = search(
            &dataset,
            &vector(row),
            Search {
                refine: Some(1),
                ..ALL_PROBES
            },
        )
        .await;
        assert_eq!(hits[0].0, format!("k{row}"), "{hits:?}");
        assert!(hits[0].1 < 1e-6, "{hits:?}");
    }
}

fn kind_pq() -> Kind {
    Kind::Pq {
        num_bits: 8,
        num_sub_vectors: SUB_VECTORS as u32,
    }
}

#[tokio::test]
async fn replace_converts_in_one_commit() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    let before = build(&mut dataset, &flat(DistanceType::L2), false)
        .await
        .unwrap();
    for (params, want) in [
        (pq(DistanceType::L2), kind_pq()),
        (flat(DistanceType::L2), Kind::Flat),
    ] {
        let version = dataset.version().version;
        let after = build(&mut dataset, &params, true).await.unwrap();
        assert_eq!(dataset.version().version, version + 1);
        let now = segments(&dataset).await;
        assert_eq!(now.len(), 1);
        assert_eq!(now[0].uuid, after.uuid);
        assert_ne!(after.uuid, before.uuid);
        assert_eq!(kind(&now[0]), want);
        let cov = &coverage(&dataset, "vector").await.unwrap()[0];
        assert!(cov.coverage_known && cov.unindexed_rows == 0, "{cov:?}");
    }
}

#[tokio::test]
async fn a_stale_conversion_loses_to_a_retrain() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    build(&mut dataset, &flat(DistanceType::L2), false)
        .await
        .unwrap();
    let read = dataset.version().version;
    let mut retrain = dataset.checkout_version(read).await.unwrap();
    let mut conversion = dataset.checkout_version(read).await.unwrap();

    let retrained = build(
        &mut retrain,
        &VectorIndexParams::ivf_flat(PARTITIONS * 2, DistanceType::L2),
        true,
    )
    .await
    .unwrap();
    let late = build(&mut conversion, &pq(DistanceType::L2), true).await;
    assert!(
        matches!(late, Err(lance::Error::RetryableCommitConflict { .. })),
        "{late:?}"
    );

    dataset.checkout_latest().await.unwrap();
    let now = segments(&dataset).await;
    assert_eq!(now.len(), 1);
    assert_eq!(now[0].uuid, retrained.uuid);
    assert_eq!(kind(&now[0]), Kind::Flat);
}

#[tokio::test]
async fn a_stale_delta_loses_to_a_conversion() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    build(&mut dataset, &flat(DistanceType::L2), false)
        .await
        .unwrap();
    append_with(&mut dataset, DistanceType::L2, ROWS..ROWS + 512, vector).await;
    let read = dataset.version().version;
    let mut conversion = dataset.checkout_version(read).await.unwrap();
    let mut delta = dataset.checkout_version(read).await.unwrap();

    let converted = build(&mut conversion, &pq(DistanceType::L2), true)
        .await
        .unwrap();
    let late = append_delta(&mut delta).await;
    assert!(
        matches!(late, Err(lance::Error::RetryableCommitConflict { .. })),
        "{late:?}"
    );

    dataset.checkout_latest().await.unwrap();
    let now = segments(&dataset).await;
    assert_eq!(now.len(), 1);
    assert_eq!(now[0].uuid, converted.uuid);
    assert_eq!(kind(&now[0]), kind_pq());
    let cov = &coverage(&dataset, "vector").await.unwrap()[0];
    assert!(cov.coverage_known && cov.unindexed_rows == 0, "{cov:?}");
}

#[tokio::test]
async fn different_names_do_not_conflict() {
    let dir = TempDir::new().unwrap();
    let dataset = write(&dir, DistanceType::L2).await;
    let read = dataset.version().version;
    let mut first = dataset.checkout_version(read).await.unwrap();
    let mut second = dataset.checkout_version(read).await.unwrap();
    for (dataset, name) in [(&mut first, "shard_a"), (&mut second, "shard_b")] {
        dataset
            .create_index(
                &["vector"],
                IndexType::Vector,
                Some(name.to_string()),
                &flat(DistanceType::L2),
                false,
            )
            .await
            .unwrap();
    }
    second.checkout_latest().await.unwrap();
    let names: HashSet<String> = second
        .load_indices()
        .await
        .unwrap()
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(names, HashSet::from(["shard_a".into(), "shard_b".into()]));
}

#[tokio::test]
async fn a_drop_racing_a_delta_keeps_the_delta() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    let original = build(&mut dataset, &pq(DistanceType::L2), false)
        .await
        .unwrap();
    append_with(&mut dataset, DistanceType::L2, ROWS..ROWS + 512, vector).await;
    let read = dataset.version().version;
    let mut delta = dataset.checkout_version(read).await.unwrap();
    let mut drop = dataset.checkout_version(read).await.unwrap();

    append_delta(&mut delta).await.unwrap();
    let added: Vec<Uuid> = segments(&delta)
        .await
        .iter()
        .map(|s| s.uuid)
        .filter(|u| *u != original.uuid)
        .collect();
    assert_eq!(added.len(), 1);
    // drop_index commits a CreateIndex with no new index, so the same-name
    // guard does not stop it; it removes the segment it read by UUID.
    drop.drop_index(INDEX_NAME).await.unwrap();

    dataset.checkout_latest().await.unwrap();
    let left: Vec<Uuid> = segments(&dataset).await.iter().map(|s| s.uuid).collect();
    assert_eq!(left, added);
}

#[tokio::test]
async fn deleted_rows_never_come_back_through_refine() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    build(&mut dataset, &pq(DistanceType::L2), false)
        .await
        .unwrap();
    let query = vector(0);
    let before = search(
        &dataset,
        &query,
        Search {
            refine: Some(2),
            ..ALL_PROBES
        },
    )
    .await;
    let gone: Vec<String> = before.iter().take(5).map(|(k, _)| k.clone()).collect();
    let predicate = gone
        .iter()
        .map(|k| format!("'{k}'"))
        .collect::<Vec<_>>()
        .join(", ");
    dataset
        .delete(&format!("key IN ({predicate})"))
        .await
        .unwrap();

    let after = search(
        &dataset,
        &query,
        Search {
            refine: Some(2),
            ..ALL_PROBES
        },
    )
    .await;
    assert_eq!(after.len(), K);
    for key in &gone {
        assert!(!keys(&after).contains(key), "{key} came back: {after:?}");
    }
}

#[tokio::test]
async fn a_postfilter_filters_the_refined_top_k() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    build(&mut dataset, &pq(DistanceType::L2), false)
        .await
        .unwrap();
    let query = vector(ROWS + 3);
    let top = search(
        &dataset,
        &query,
        Search {
            refine: Some(2),
            ..ALL_PROBES
        },
    )
    .await;
    let filter = "bucket < 50";
    let post = search(
        &dataset,
        &query,
        Search {
            refine: Some(2),
            filter: Some(filter),
            prefilter: false,
            ..ALL_PROBES
        },
    )
    .await;
    let rows: HashMap<String, u32> = (0..ROWS).map(|i| (format!("k{i}"), bucket(i))).collect();
    let want: HashSet<String> = top
        .iter()
        .filter(|(k, _)| rows[k] < 50)
        .map(|(k, _)| k.clone())
        .collect();
    assert!(!want.is_empty() && want.len() < K, "{top:?}");
    assert_eq!(keys(&post), want);
}

#[tokio::test]
async fn a_prefilter_widens_to_k_times_factor_candidates() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    build(&mut dataset, &pq(DistanceType::L2), false)
        .await
        .unwrap();
    let probes = probes_for(PARTITIONS);
    let query = vector(ROWS + 11);
    let truth = exact(&dataset, &query, DistanceType::L2).await;
    let filter = "bucket < 5";
    let rows: HashMap<String, u32> = (0..ROWS).map(|i| (format!("k{i}"), bucket(i))).collect();
    let factor = 2;

    // The design: ask for k × factor candidates, refine without extra.
    let widened = search(
        &dataset,
        &query,
        Search {
            k: K * factor,
            refine: Some(1),
            filter: Some(filter),
            probes: Some((probes.min, probes.max)),
            ..ALL_PROBES
        },
    )
    .await;
    assert_eq!(widened.len(), K * factor, "{widened:?}");
    for (key, distance) in &widened {
        assert!(rows[key] < 5, "{key}");
        assert!(close(*distance, truth[key]), "{key}");
    }

    // Lance's own refine under a prefilter still returns k rows.
    let native = search(
        &dataset,
        &query,
        Search {
            refine: Some(factor as u32),
            filter: Some(filter),
            probes: Some((probes.min, probes.max)),
            ..ALL_PROBES
        },
    )
    .await;
    assert_eq!(native.len(), K);
    for (key, distance) in &native {
        assert!(rows[key] < 5 && close(*distance, truth[key]), "{key}");
    }
}

#[tokio::test]
async fn cosine_zero_vectors_leave_pq_untrainable() {
    let dir = TempDir::new().unwrap();
    // Every row but 100 is a zero vector, which cosine cannot normalize.
    let mut dataset = write_with(&dir, DistanceType::Cosine, ROWS, |i| {
        if i < 100 { vector(i) } else { vec![0.0; DIM] }
    })
    .await;
    let params = VectorIndexParams::ivf_pq(1, 8, SUB_VECTORS, DistanceType::Cosine, 50);
    let error = build(&mut dataset, &params, false).await.unwrap_err();
    assert!(
        error.to_string().contains("Not enough rows to train PQ"),
        "{error}"
    );
    // IVF_FLAT trains nothing per sub-vector, so it still builds.
    build(
        &mut dataset,
        &VectorIndexParams::ivf_flat(1, DistanceType::Cosine),
        false,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_chosen_uuid_names_the_index_directory() {
    let dir = TempDir::new().unwrap();
    let mut dataset = write(&dir, DistanceType::L2).await;
    let params = pq(DistanceType::L2);
    let chosen = Uuid::new_v4();
    let built = dataset
        .create_index_builder(&["vector"], IndexType::Vector, &params)
        .name(INDEX_NAME.to_string())
        .index_uuid(chosen)
        .await
        .unwrap();
    assert_eq!(built.uuid, chosen);
    let indices = dir.path().join("_indices");
    assert!(indices.join(chosen.to_string()).is_dir());

    // A build that never commits, as a worker killed before its commit,
    // leaves its files under the UUID it was given.
    let orphan = Uuid::new_v4();
    dataset
        .create_index_builder(&["vector"], IndexType::Vector, &params)
        .name(INDEX_NAME.to_string())
        .replace(true)
        .index_uuid(orphan)
        .execute_uncommitted()
        .await
        .unwrap();
    assert!(indices.join(orphan.to_string()).is_dir());
    assert!(segments(&dataset).await.iter().all(|s| s.uuid != orphan));

    // Cleanup as the worker runs it leaves files it cannot verify alone.
    let policy = CleanupPolicy {
        before_timestamp: Some(chrono::Utc::now()),
        delete_unverified: false,
        ..Default::default()
    };
    cleanup_old_versions(&dataset, policy).await.unwrap();
    assert!(indices.join(orphan.to_string()).is_dir());

    // Removing the directory by its UUID touches nothing the table reads.
    std::fs::remove_dir_all(indices.join(orphan.to_string())).unwrap();
    let hits = search(
        &dataset,
        &vector(5),
        Search {
            refine: Some(1),
            ..ALL_PROBES
        },
    )
    .await;
    assert_eq!(hits[0].0, "k5");
}
