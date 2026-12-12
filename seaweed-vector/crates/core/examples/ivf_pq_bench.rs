//! IVF_PQ phase 0 benchmark on plain Lance (`seaweed-vector/docs/ivf-pq.md`).
//!
//! Writes a clustered synthetic table, builds IVF_FLAT, measures it, then
//! replaces it with IVF_PQ and measures PQ without refine and with each
//! refine factor, unfiltered and under scattered filters. As the engine does,
//! a search asks Lance for `topK + min(topK, 100)` rows (`k` below) and keeps
//! the first topK. Probes follow the
//! engine's `probes_for`; a filtered PQ search asks Lance for `k × factor`
//! candidates and refines them without extra (the design), and also runs
//! Lance's own `refine(factor)` for comparison.
//!
//! Reports recall@k against an exact search, p50/p99 latency, bytes and read
//! operations per query, index size, build time, peak RSS and peak temporary
//! disk during each build. Writes the report as JSON with `--report`, and
//! exits non-zero with `--gate` when the phase 0 exit criteria fail.
//!
//! Point `TMPDIR` at a directory of its own: Lance spills index builds there,
//! and the benchmark reports how much it grew.
//!
//! ```text
//! cargo run --release --example ivf_pq_bench -- --rows 1000000 --dim 384 --metric cosine --gate
//! ```

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use arrow_array::types::Float32Type;
use arrow_array::{
    Array, FixedSizeListArray, Float32Array, RecordBatch, RecordBatchIterator, StringArray,
    UInt32Array,
};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use clap::{Parser, ValueEnum};
use lance::Dataset;
use lance::dataset::WriteParams;
use lance::dataset::cleanup::{CleanupPolicy, cleanup_old_versions};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance_index::IndexType;
use lance_linalg::distance::DistanceType;
use serde::Serialize;
use weed_vector_core::index::{INDEX_NAME, partitions_for, probes_for};

#[derive(Clone, Copy, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
enum Metric {
    L2,
    Cosine,
    Dot,
}

impl Metric {
    fn lance(self) -> DistanceType {
        match self {
            Metric::L2 => DistanceType::L2,
            Metric::Cosine => DistanceType::Cosine,
            Metric::Dot => DistanceType::Dot,
        }
    }

    fn metadata(self) -> &'static str {
        match self {
            Metric::L2 => "L2",
            Metric::Cosine => "COSINE",
            Metric::Dot => "DOT_PRODUCT",
        }
    }
}

#[derive(Parser, Debug, Clone, Serialize)]
#[command(about = "IVF_PQ phase 0 benchmark on plain Lance")]
struct Args {
    #[arg(long, default_value_t = 1_000_000)]
    rows: usize,
    #[arg(long, default_value_t = 384)]
    dim: usize,
    #[arg(long, value_enum, default_value_t = Metric::Cosine)]
    metric: Metric,
    /// Shared centres the vectors are drawn around, as PERF_CLUSTERS.
    #[arg(long, default_value_t = 1000)]
    centres: usize,
    /// Spread around a centre, as PERF_NOISE.
    #[arg(long, default_value_t = 0.3)]
    noise: f32,
    /// Dimensions of the latent space the vectors are drawn in, then
    /// embedded into `dim`, as embeddings have a low intrinsic dimension.
    /// 0 draws noise in all `dim` dimensions, as the perf suite does: every
    /// point of a cluster is then nearly as far as any other, the worst case
    /// for a quantizer.
    #[arg(long, default_value_t = 32)]
    latent_dim: usize,
    /// Real vectors instead of synthetic ones: raw little-endian f32,
    /// row-major, `dim` per row. The table takes the first `rows`.
    #[arg(long, requires = "queries_file")]
    vectors_file: Option<PathBuf>,
    /// Queries for `vectors_file`, in the same format; the first `queries`.
    #[arg(long, requires = "vectors_file")]
    queries_file: Option<PathBuf>,
    #[arg(long, default_value_t = 200)]
    queries: usize,
    /// topK; Lance is asked for topK + min(topK, 100) rows, as the engine does.
    #[arg(long, default_value_t = 10)]
    k: usize,
    /// Refine factors to measure; 0 is PQ without refine.
    #[arg(long, value_delimiter = ',', default_values_t = [0u32, 1, 2, 4])]
    factors: Vec<u32>,
    /// Filters to measure, as the percent of rows that match; 100 is none.
    #[arg(long, value_delimiter = ',', default_values_t = [100u32, 10, 1])]
    filters: Vec<u32>,
    /// Target dimensions per PQ sub-vector, as `pq_sub_vector_dim`.
    #[arg(long, default_value_t = 8)]
    sub_vector_dim: usize,
    /// IVF partitions; defaults to the worker's `partitions_for(rows)`.
    #[arg(long)]
    partitions: Option<usize>,
    /// Rows per data file.
    #[arg(long, default_value_t = 131_072)]
    rows_per_file: usize,
    /// Where the table goes; a directory of its own under the working
    /// directory by default, removed afterwards.
    #[arg(long)]
    dir: Option<PathBuf>,
    #[arg(long)]
    report: Option<PathBuf>,
    /// Fail unless the phase 0 exit criteria hold.
    #[arg(long)]
    gate: bool,
    /// The refine factor the recall gate checks (the design's F).
    #[arg(long, default_value_t = 2)]
    gate_factor: u32,
    #[arg(long, default_value_t = 0.9)]
    gate_recall: f64,
    /// IVF_PQ must be at least this many times smaller than IVF_FLAT.
    #[arg(long, default_value_t = 8.0)]
    gate_ratio: f64,
    #[arg(long, default_value_t = 3600.0)]
    gate_build_seconds: f64,
}

// ---------------------------------------------------------------------------
// Data: every vector is a pure function of its row number, so the exact
// search regenerates rows instead of holding the table in memory.

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// A uniform float in (0, 1].
fn uniform(seed: u64) -> f32 {
    ((mix(seed) >> 40) as f32 + 1.0) / (1u64 << 24) as f32
}

/// A standard normal, Box-Muller.
fn gauss(seed: u64) -> f32 {
    let u = uniform(seed);
    let v = uniform(seed ^ 0xa5a5_a5a5_a5a5_a5a5);
    (-2.0 * u.ln()).sqrt() * (std::f32::consts::TAU * v).cos()
}

struct Data {
    dim: usize,
    /// Real vectors (`--vectors-file`) followed by real queries, row-major.
    loaded: Option<Vec<f32>>,
    noise: f32,
    /// Centres in the latent space, or in the vector space without one.
    centres: Vec<Vec<f32>>,
    /// `dim × latent` row-major: embeds a latent point into the vector
    /// space. None draws noise in all `dim` dimensions.
    projection: Option<Vec<f32>>,
    latent: usize,
}

impl Data {
    fn new(args: &Args) -> Self {
        let latent = if args.latent_dim == 0 {
            args.dim
        } else {
            args.latent_dim
        };
        let centres = (0..args.centres.max(1))
            .map(|c| {
                (0..latent)
                    .map(|d| gauss(((c as u64) << 20 | d as u64) ^ 0xc3a7))
                    .collect()
            })
            .collect();
        let scale = 1.0 / (latent as f32).sqrt();
        let projection = (args.latent_dim > 0).then(|| {
            (0..args.dim * latent)
                .map(|j| scale * gauss(j as u64 ^ 0x9a0f_0000_0000))
                .collect()
        });
        Data {
            dim: args.dim,
            loaded: None,
            noise: args.noise,
            centres,
            projection,
            latent,
        }
    }

    /// Reads `rows` vectors then `queries` queries; shrinks `rows` and
    /// `queries` to what the files hold.
    fn load(args: &mut Args) -> Result<Self> {
        let read = |path: &Path, want: usize| -> Result<Vec<f32>> {
            let bytes = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
            let row = args.dim * 4;
            if bytes.len() % row != 0 {
                bail!(
                    "{} is not a whole number of {}-dimension rows",
                    path.display(),
                    args.dim
                );
            }
            let rows = (bytes.len() / row).min(want);
            Ok(bytes[..rows * row]
                .chunks_exact(4)
                .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
                .collect())
        };
        let mut loaded = read(args.vectors_file.as_ref().unwrap(), args.rows)?;
        args.rows = loaded.len() / args.dim;
        let queries = read(args.queries_file.as_ref().unwrap(), args.queries)?;
        args.queries = queries.len() / args.dim;
        loaded.extend(queries);
        Ok(Data {
            dim: args.dim,
            loaded: Some(loaded),
            noise: 0.0,
            centres: Vec::new(),
            projection: None,
            latent: 0,
        })
    }

    /// Row `i`'s vector; rows past the table are the queries. Without a
    /// latent space it is a centre plus noise in every dimension, as the
    /// perf suite draws; with one, a centre plus noise in the latent space,
    /// embedded into `dim`, plus a little noise in every dimension.
    fn vector_into(&self, i: u64, out: &mut Vec<f32>) {
        out.clear();
        if let Some(loaded) = &self.loaded {
            let at = i as usize * self.dim;
            out.extend_from_slice(&loaded[at..at + self.dim]);
            return;
        }
        let centre = &self.centres[(mix(i) % self.centres.len() as u64) as usize];
        let base = i.wrapping_mul(self.latent as u64);
        let point = centre
            .iter()
            .enumerate()
            .map(|(d, c)| c + self.noise * gauss(base.wrapping_add(d as u64) ^ 0x5eed));
        match &self.projection {
            None => out.extend(point),
            Some(projection) => {
                let point: Vec<f32> = point.collect();
                let base = i.wrapping_mul(self.dim as u64);
                out.extend((0..self.dim).map(|d| {
                    let row = &projection[d * self.latent..(d + 1) * self.latent];
                    let embedded: f32 = row.iter().zip(&point).map(|(w, z)| w * z).sum();
                    embedded + AMBIENT_NOISE * gauss(base.wrapping_add(d as u64) ^ 0xa3b1)
                }));
            }
        }
    }

    fn vector(&self, i: u64) -> Vec<f32> {
        let mut out = Vec::with_capacity(self.dim);
        self.vector_into(i, &mut out);
        out
    }
}

/// Noise in every dimension on top of an embedded latent point.
const AMBIENT_NOISE: f32 = 0.01;

/// Rows spread over 100 buckets by hash: a `bucket < p` filter keeps p % of
/// the rows, scattered over every partition.
fn bucket(i: u64) -> u32 {
    (mix(i ^ 0xb0c4_b0c4) % 100) as u32
}

fn schema(args: &Args) -> Arc<Schema> {
    let vector = Field::new(
        "vector",
        DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, true)),
            args.dim as i32,
        ),
        false,
    )
    .with_metadata(
        [(
            "distance_metric".to_string(),
            args.metric.metadata().to_string(),
        )]
        .into(),
    );
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        vector,
        Field::new("bucket", DataType::UInt32, false),
    ]))
}

async fn write_table(args: &Args, data: Arc<Data>, uri: &str) -> Result<Dataset> {
    const BATCH: usize = 16_384;
    let schema = schema(args);
    let rows = args.rows;
    let dim = args.dim;
    let batch_schema = schema.clone();
    let batches = (0..rows.div_ceil(BATCH)).map(move |b| {
        let start = b * BATCH;
        let end = (start + BATCH).min(rows);
        let mut scratch = Vec::with_capacity(dim);
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            (start..end).map(|i| {
                data.vector_into(i as u64, &mut scratch);
                Some(scratch.iter().copied().map(Some).collect::<Vec<_>>())
            }),
            dim as i32,
        );
        RecordBatch::try_new(
            batch_schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (start..end).map(|i| format!("k{i}")),
                )),
                Arc::new(vectors),
                Arc::new(UInt32Array::from_iter_values(
                    (start..end).map(|i| bucket(i as u64)),
                )),
            ],
        )
        .map_err(|e| ArrowError::ExternalError(Box::new(e)))
    });
    let reader = RecordBatchIterator::new(batches, schema);
    let params = WriteParams {
        max_rows_per_file: args.rows_per_file,
        ..Default::default()
    };
    Ok(Dataset::write(reader, uri, Some(params)).await?)
}

// ---------------------------------------------------------------------------
// Exact search.

fn distance(metric: Metric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        Metric::L2 => a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum(),
        Metric::Dot => 1.0 - a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>(),
        Metric::Cosine => {
            let (mut dot, mut na, mut nb) = (0.0f32, 0.0f32, 0.0f32);
            for (x, y) in a.iter().zip(b) {
                dot += x * y;
                na += x * x;
                nb += y * y;
            }
            1.0 - dot / (na.sqrt() * nb.sqrt())
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
struct Candidate(f32, u32);

impl Eq for Candidate {}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0).then(self.1.cmp(&other.1))
    }
}

fn push(heap: &mut BinaryHeap<Candidate>, k: usize, c: Candidate) {
    if heap.len() < k {
        heap.push(c);
    } else if heap.peek().is_some_and(|worst| c < *worst) {
        heap.pop();
        heap.push(c);
    }
}

/// For each filter and query, the keys of the exact top-k among the rows
/// the filter keeps. One pass over the rows, split across threads.
fn ground_truth(args: &Args, data: &Data, queries: &[Vec<f32>]) -> Vec<Vec<HashSet<String>>> {
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let chunk = args.rows.div_ceil(threads);
    let heaps: Vec<Vec<Vec<BinaryHeap<Candidate>>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                scope.spawn(move || {
                    let mut heaps = vec![
                        vec![BinaryHeap::with_capacity(args.k + 1); queries.len()];
                        args.filters.len()
                    ];
                    let mut row = Vec::with_capacity(args.dim);
                    for i in (t * chunk)..((t + 1) * chunk).min(args.rows) {
                        data.vector_into(i as u64, &mut row);
                        let b = bucket(i as u64);
                        for (q, query) in queries.iter().enumerate() {
                            let c = Candidate(distance(args.metric, query, &row), i as u32);
                            for (f, percent) in args.filters.iter().enumerate() {
                                if b < *percent {
                                    push(&mut heaps[f][q], args.k, c);
                                }
                            }
                        }
                    }
                    heaps
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    (0..args.filters.len())
        .map(|f| {
            (0..queries.len())
                .map(|q| {
                    let mut merged = BinaryHeap::with_capacity(args.k + 1);
                    for part in &heaps {
                        for c in part[f][q].iter() {
                            push(&mut merged, args.k, *c);
                        }
                    }
                    merged.into_iter().map(|c| format!("k{}", c.1)).collect()
                })
                .collect()
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Resources.

fn dir_size(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_size(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

/// Peak resident memory of this process, from /proc; None off Linux.
fn peak_rss() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

/// Resets the peak RSS so it measures what follows; false when the kernel
/// does not allow it.
fn reset_peak_rss() -> bool {
    std::fs::write("/proc/self/clear_refs", "5").is_ok()
}

#[derive(Serialize, Debug, Default, Clone)]
struct Build {
    index_type: String,
    partitions: usize,
    num_sub_vectors: Option<usize>,
    seconds: f64,
    index_bytes: u64,
    /// Peak RSS during the build; the whole run's when it cannot be reset.
    peak_rss_bytes: Option<u64>,
    peak_rss_reset: bool,
    /// How much TMPDIR grew at most during the build.
    peak_temp_bytes: u64,
}

async fn build(
    dataset: &mut Dataset,
    uri: &Path,
    params: &VectorIndexParams,
    index_type: &str,
    partitions: usize,
    num_sub_vectors: Option<usize>,
) -> Result<Build> {
    let temp = std::env::temp_dir();
    let baseline = dir_size(&temp);
    let peak_temp = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (peak_temp, stop, temp) = (peak_temp.clone(), stop.clone(), temp.clone());
        std::thread::spawn(move || {
            while !stop.load(AtomicOrdering::Relaxed) {
                let grown = dir_size(&temp).saturating_sub(baseline);
                peak_temp.fetch_max(grown, AtomicOrdering::Relaxed);
                std::thread::sleep(Duration::from_millis(250));
            }
        })
    };
    let peak_rss_reset = reset_peak_rss();
    let started = Instant::now();
    let built = dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some(INDEX_NAME.to_string()),
            params,
            true,
        )
        .await
        .with_context(|| format!("build {index_type}"));
    let seconds = started.elapsed().as_secs_f64();
    stop.store(true, AtomicOrdering::Relaxed);
    sampler.join().unwrap();
    let built = built?;
    dataset.checkout_latest().await?;
    Ok(Build {
        index_type: index_type.to_string(),
        partitions,
        num_sub_vectors,
        seconds,
        index_bytes: dir_size(&uri.join("_indices").join(built.uuid.to_string())),
        peak_rss_bytes: peak_rss(),
        peak_rss_reset,
        peak_temp_bytes: peak_temp.load(AtomicOrdering::Relaxed),
    })
}

/// The design's `num_sub_vectors`: a divisor of `dim` with 2 ≤ d ≤ 16
/// dimensions per sub-vector and at least 4 sub-vectors, d closest to the
/// target, the larger d on a tie. None keeps the table on IVF_FLAT.
fn num_sub_vectors(dim: usize, target: usize) -> Option<usize> {
    let target = target.clamp(2, 16) as i64;
    (2..=16usize)
        .filter(|d| dim.is_multiple_of(*d) && dim / d >= 4)
        .min_by_key(|d| ((*d as i64 - target).abs(), std::cmp::Reverse(*d)))
        .map(|d| dim / d)
}

// ---------------------------------------------------------------------------
// Searches.

#[derive(Serialize, Debug, Clone)]
struct Measured {
    index_type: String,
    /// "none", or "design" (filtered: nearest(k × factor) + refine(1)) and
    /// "lance" (nearest(k) + refine(factor)).
    refine: String,
    factor: u32,
    filter_percent: u32,
    recall: f64,
    p50_ms: f64,
    p99_ms: f64,
    read_ops_per_query: f64,
    read_bytes_per_query: f64,
}

#[derive(Clone, Copy)]
enum Refine {
    None,
    Design(u32),
    Lance(u32),
}

async fn run(
    args: &Args,
    dataset: &Dataset,
    partitions: usize,
    queries: &[Vec<f32>],
    truth: &[HashSet<String>],
    percent: u32,
    refine: Refine,
) -> Result<(f64, Vec<Duration>, f64, f64)> {
    let probes = probes_for(partitions);
    let filter = (percent < 100).then(|| format!("bucket < {percent}"));
    let store = dataset.object_store(None).await?;
    // The engine asks Lance for topK + min(topK, 100) rows (`QueryVectors`)
    // and returns the first topK; the extra rows also feed the refine.
    let fetch_k = args.k + args.k.min(100);
    let one = |query: &Vec<f32>| {
        let filter = filter.clone();
        let query = Float32Array::from(query.clone());
        async move {
            let mut scan = dataset.scan();
            scan.project(&["key"])?;
            let (fetch, factor) = match (refine, filter.is_some()) {
                (Refine::None, _) => (fetch_k, None),
                (Refine::Design(f), true) => (fetch_k * f as usize, Some(1)),
                (Refine::Design(f), false) | (Refine::Lance(f), _) => (fetch_k, Some(f)),
            };
            scan.nearest("vector", &query, fetch)?;
            if let Some(f) = factor {
                scan.refine(f);
            }
            // As the engine does on every query.
            scan.distance_metric(args.metric.lance());
            scan.minimum_nprobes(probes.min);
            scan.maximum_nprobes(probes.max);
            if let Some(filter) = &filter {
                scan.filter(filter)?;
                scan.prefilter(true);
            }
            let batch = scan.try_into_batch().await?;
            let keys = batch["key"]
                .as_any()
                .downcast_ref::<StringArray>()
                .context("key column")?;
            Ok::<Vec<String>, anyhow::Error>(
                (0..batch.num_rows().min(args.k))
                    .map(|i| keys.value(i).to_string())
                    .collect(),
            )
        }
    };
    for query in queries.iter().take(10) {
        one(query).await?;
    }
    store.io_stats_incremental();
    let mut latencies = Vec::with_capacity(queries.len());
    let mut found = 0usize;
    let mut wanted = 0usize;
    for (query, want) in queries.iter().zip(truth) {
        let started = Instant::now();
        let hits = one(query).await?;
        latencies.push(started.elapsed());
        found += hits.iter().filter(|k| want.contains(*k)).count();
        wanted += want.len().min(args.k);
    }
    let io = store.io_stats_incremental();
    let n = queries.len().max(1) as f64;
    Ok((
        found as f64 / wanted.max(1) as f64,
        latencies,
        io.read_iops as f64 / n,
        io.read_bytes as f64 / n,
    ))
}

fn percentile(sorted: &[Duration], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i].as_secs_f64() * 1000.0
}

#[allow(clippy::too_many_arguments)]
async fn measure(
    args: &Args,
    dataset: &Dataset,
    partitions: usize,
    queries: &[Vec<f32>],
    truth: &[Vec<HashSet<String>>],
    index_type: &str,
    refines: &[Refine],
    out: &mut Vec<Measured>,
) -> Result<()> {
    for (f, percent) in args.filters.iter().enumerate() {
        for refine in refines {
            if matches!(refine, Refine::Lance(_)) && *percent == 100 {
                // Unfiltered, the design already is Lance's refine.
                continue;
            }
            let (recall, mut latencies, ops, bytes) = run(
                args, dataset, partitions, queries, &truth[f], *percent, *refine,
            )
            .await?;
            latencies.sort();
            let (name, factor) = match refine {
                Refine::None => ("none", 0),
                Refine::Design(f) => ("design", *f),
                Refine::Lance(f) => ("lance", *f),
            };
            let m = Measured {
                index_type: index_type.to_string(),
                refine: name.to_string(),
                factor,
                filter_percent: *percent,
                recall,
                p50_ms: percentile(&latencies, 0.5),
                p99_ms: percentile(&latencies, 0.99),
                read_ops_per_query: ops,
                read_bytes_per_query: bytes,
            };
            println!(
                "{:<9} refine={:<6} f={} filter={:>3}%  recall@{}={:.3}  p50={:.1}ms p99={:.1}ms  reads/q={:.1} bytes/q={:.0}",
                m.index_type,
                m.refine,
                m.factor,
                m.filter_percent,
                args.k,
                m.recall,
                m.p50_ms,
                m.p99_ms,
                m.read_ops_per_query,
                m.read_bytes_per_query
            );
            out.push(m);
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct Report {
    args: Args,
    raw_vector_bytes: u64,
    builds: Vec<Build>,
    searches: Vec<Measured>,
    gates: Vec<Gate>,
}

#[derive(Serialize)]
struct Gate {
    name: String,
    value: f64,
    limit: f64,
    passed: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = Args::parse();
    let data = Arc::new(if args.vectors_file.is_some() {
        Data::load(&mut args)?
    } else {
        Data::new(&args)
    });
    let Some(sub_vectors) = num_sub_vectors(args.dim, args.sub_vector_dim) else {
        bail!(
            "dimension {} has no PQ split; the design keeps such a table on IVF_FLAT",
            args.dim
        );
    };
    let partitions = args.partitions.unwrap_or_else(|| partitions_for(args.rows));
    let dir = args
        .dir
        .clone()
        .unwrap_or_else(|| std::env::current_dir().unwrap().join("ivf-pq-bench-data"));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    let uri = dir.to_str().context("table path")?.to_string();
    println!(
        "{} rows × {} dims, {:?}, {} centres, noise {}, latent {}; {} partitions, {} sub-vectors; TMPDIR {}",
        args.rows,
        args.dim,
        args.metric,
        args.centres,
        args.noise,
        args.latent_dim,
        partitions,
        sub_vectors,
        std::env::temp_dir().display()
    );

    if let Some(path) = &args.vectors_file {
        println!("vectors from {}", path.display());
    }
    let started = Instant::now();
    let mut dataset = write_table(&args, data.clone(), &uri).await?;
    println!("wrote the table in {:.1}s", started.elapsed().as_secs_f64());

    let queries: Vec<Vec<f32>> = (0..args.queries)
        .map(|q| data.vector((args.rows + q) as u64))
        .collect();
    let started = Instant::now();
    let truth = ground_truth(&args, &data, &queries);
    println!("exact search in {:.1}s", started.elapsed().as_secs_f64());

    let metric = args.metric.lance();
    let mut builds = Vec::new();
    let mut searches = Vec::new();

    let flat = build(
        &mut dataset,
        &dir,
        &VectorIndexParams::ivf_flat(partitions, metric),
        "IVF_FLAT",
        partitions,
        None,
    )
    .await?;
    println!("{flat:?}");
    builds.push(flat);
    measure(
        &args,
        &dataset,
        partitions,
        &queries,
        &truth,
        "IVF_FLAT",
        &[Refine::None],
        &mut searches,
    )
    .await?;

    let pq = build(
        &mut dataset,
        &dir,
        &VectorIndexParams::ivf_pq(partitions, 8, sub_vectors, metric, 50),
        "IVF_PQ",
        partitions,
        Some(sub_vectors),
    )
    .await?;
    println!("{pq:?}");
    builds.push(pq);
    // The IVF_FLAT files are no longer referenced; free the disk.
    cleanup_old_versions(
        &dataset,
        CleanupPolicy {
            before_timestamp: Some(chrono::Utc::now()),
            delete_unverified: true,
            ..Default::default()
        },
    )
    .await?;
    let mut refines = Vec::new();
    for factor in &args.factors {
        if *factor == 0 {
            refines.push(Refine::None);
        } else {
            refines.push(Refine::Design(*factor));
            refines.push(Refine::Lance(*factor));
        }
    }
    measure(
        &args,
        &dataset,
        partitions,
        &queries,
        &truth,
        "IVF_PQ",
        &refines,
        &mut searches,
    )
    .await?;

    let mut gates = Vec::new();
    let recall = searches
        .iter()
        .find(|m| {
            m.index_type == "IVF_PQ"
                && m.refine == "design"
                && m.factor == args.gate_factor
                && m.filter_percent == 100
        })
        .map(|m| m.recall);
    if let Some(recall) = recall {
        gates.push(Gate {
            name: format!("recall@{} unfiltered, factor {}", args.k, args.gate_factor),
            value: recall,
            limit: args.gate_recall,
            passed: recall >= args.gate_recall,
        });
    }
    let ratio = builds[0].index_bytes as f64 / builds[1].index_bytes.max(1) as f64;
    gates.push(Gate {
        name: "IVF_FLAT / IVF_PQ index size".to_string(),
        value: ratio,
        limit: args.gate_ratio,
        passed: ratio >= args.gate_ratio,
    });
    gates.push(Gate {
        name: "IVF_PQ build seconds".to_string(),
        value: builds[1].seconds,
        limit: args.gate_build_seconds,
        passed: builds[1].seconds < args.gate_build_seconds,
    });
    for gate in &gates {
        println!(
            "gate {}: {:.3} (limit {}) {}",
            gate.name,
            gate.value,
            gate.limit,
            if gate.passed { "ok" } else { "FAILED" }
        );
    }

    let report = Report {
        raw_vector_bytes: (args.rows * args.dim * 4) as u64,
        args: args.clone(),
        builds,
        searches,
        gates,
    };
    if let Some(path) = &args.report {
        std::fs::write(path, serde_json::to_string_pretty(&report)?)?;
    }
    if args.dir.is_none() {
        std::fs::remove_dir_all(&dir)?;
    }
    if args.gate && (recall.is_none() || report.gates.iter().any(|g| !g.passed)) {
        bail!("phase 0 exit criteria failed");
    }
    Ok(())
}
