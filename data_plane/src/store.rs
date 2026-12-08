//! The data plane's time-indexed store, which the executor reads through
//! `asap_executor::sources::DataStore`:
//!
//! - **raw data**: every Remote Write sample of a metric some `Scan` of the
//!   plan reads, as a time series table `(ts, value,
//!   $promql_series_identity, labels...)`. A read
//!   returns the samples in the request's time range; the executor's own
//!   `TimeRange`s keep each window, an instant selector's latest sample per
//!   series, and drop Prometheus stale markers.
//! - **materialized views**: each view's rows, appended by the ingestion
//!   run that refreshed them with the `(start, end]` they cover, kept for
//!   the view's `retention_ms` ([`ViewStore`]). A read returns exactly the
//!   rows tiling the requested range and fails when one is missing.
//!
//! Raw samples are held columnar, by pane ([`RawData`]): a Remote Write
//! request's samples of a pane become one immutable chunk, a pane the
//! watermark has passed is compacted into one chunk, and eviction drops
//! whole panes. A series' identity text is computed once, when it is
//! interned, and each row holds an index into its chunk's series.
//!
//! The views have a second, query-time partition ([`QueryTimeResults`]):
//! each query-time `OneEvaluation` node's output at one evaluation time,
//! computed once and shared by the queries at that time.
//!
//! A run reads a [`RunStore`]: an immutable snapshot sharing both parts.
//! Each copy of a part has one writer (raw data: each ingest shard, for
//! its own series; views: the precompute committer), which changes it
//! (copy on write: clones share every chunk and batch); the copies are
//! published ([`PublishedStore`]; raw data by the ingest coordinator), so
//! a run never sees a change and never blocks one.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};

use asap_executor::arrow::array::{
    Array, ArrayRef, DictionaryArray, Float64Array, StringArray, TimestampMillisecondArray,
    UInt32Array,
};
use asap_executor::arrow::datatypes::UInt32Type;
use asap_executor::planner::ir::operator::Source;
use asap_executor::planner::ir::schema::{DataType, FieldDataType, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::plan::materialized_view::MaterializedView;
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_executor::runtime::{OutputStream, RunContext};
use asap_executor::sources::{DataStore, MaterializedViewRequest, RawDataRequest};
use asap_executor::values::{Batch, BatchColumn, SchemaRef};
use asap_executor::Error;
use futures::{stream, StreamExt};

use crate::ingestion::window_end;
use crate::label_selection::LabelSelection;
use crate::metrics::{PhaseStats, Timer};
use crate::persist::{ViewRead, WindowLocation};
use crate::series_ids::Series;
use crate::window_cache::{WindowCache, WindowKey};

/// One raw sample: its series (interned: its id and full label set,
/// `__name__` included), time and value. A row of a table with a series
/// key ([`crate::table_layout`]) also carries its fields: the labels not in
/// its key, by name, sorted by name; empty for every other sample.
#[derive(Debug, Clone, PartialEq)]
pub struct RawSample {
    pub labels: &'static Series,
    pub timestamp_ms: i64,
    pub value: f64,
    pub fields: RowFields,
}

/// A row's fields: `(column name, text)`, sorted by name.
pub type RowFields = Box<[(&'static str, Box<str>)]>;

/// Raw samples of one metric, columnar and immutable: one Remote Write
/// request's samples of a pane, or a closed pane's samples compacted into
/// one chunk. Rows keep arrival order, except in a compacted chunk with
/// fields (a table stored by series key), whose rows are sorted by series,
/// then time (ties in arrival order).
#[derive(Debug)]
struct Chunk {
    time: TimestampMillisecondArray,
    value: Float64Array,
    /// Each row's series, as an index into `series`.
    codes: UInt32Array,
    /// The chunk's distinct series, in order of their first row.
    series: Vec<&'static Series>,
    /// A keyed table's fields (its labels outside the series key), sorted
    /// by name: each row's text, dictionary-coded over the chunk's
    /// distinct values (`''` for a row without the field).
    fields: Vec<(&'static str, TextColumn)>,
    /// Rows sorted by series, then time.
    sorted: bool,
    /// The columns built from the series' labels (each a dictionary: a
    /// label's over its distinct values, [`Self::label_column`]; the
    /// series identity's keyed by `codes`, one entry per series), built by
    /// the first read that needs one and shared by every later read, for
    /// the chunk's life.
    built: Mutex<ahash::HashMap<ColumnKind, ArrayRef>>,
    /// The oldest and newest sample time.
    time_bounds_ms: (i64, i64),
    /// Above the id of every series in `series`.
    series_ids_end: usize,
}

/// A text column: `u32` codes over its distinct values.
type TextColumn = DictionaryArray<UInt32Type>;

/// Builds a [`TextColumn`]: one code per distinct text, in order of first
/// appearance.
#[derive(Default)]
struct TextBuilder<'a> {
    code_of: ahash::HashMap<&'a str, u32>,
    texts: Vec<&'a str>,
    keys: Vec<u32>,
}

impl<'a> TextBuilder<'a> {
    fn push(&mut self, text: &'a str) {
        let code = *self.code_of.entry(text).or_insert_with(|| {
            self.texts.push(text);
            self.texts.len() as u32 - 1
        });
        self.keys.push(code);
    }

    fn finish(self) -> TextColumn {
        DictionaryArray::new(
            UInt32Array::from(self.keys),
            Arc::new(StringArray::from(self.texts)),
        )
    }
}

/// The text of `column` at `row`.
fn text_at(column: &TextColumn, row: usize) -> &str {
    let texts = column
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("text columns are dictionaries over strings");
    texts.value(column.keys().value(row) as usize)
}

/// The field `name` of a row's fields (sorted by name); `''` without it.
fn field_text<'a>(fields: &'a RowFields, name: &str) -> &'a str {
    match fields.binary_search_by(|(n, _)| (*n).cmp(name)) {
        Ok(index) => &fields[index].1,
        Err(_) => "",
    }
}

impl Chunk {
    /// `rows` (series, time, value), in order; `None` when there is none.
    fn new(rows: impl Iterator<Item = (&'static Series, i64, f64)>) -> Option<Self> {
        let mut code_of: ahash::HashMap<u32, u32> = ahash::HashMap::default();
        let mut series: Vec<&'static Series> = Vec::new();
        let (mut times, mut values, mut codes) = (Vec::new(), Vec::new(), Vec::new());
        for (row_series, time, value) in rows {
            let code = *code_of.entry(row_series.id).or_insert_with(|| {
                series.push(row_series);
                series.len() as u32 - 1
            });
            times.push(time);
            values.push(value);
            codes.push(code);
        }
        Self::from_parts(times, values, codes, series, Vec::new(), false)
    }

    fn from_parts(
        times: Vec<i64>,
        values: Vec<f64>,
        codes: Vec<u32>,
        series: Vec<&'static Series>,
        fields: Vec<(&'static str, TextColumn)>,
        sorted: bool,
    ) -> Option<Self> {
        let time_bounds_ms = (*times.iter().min()?, *times.iter().max()?);
        let series_ids_end = series.iter().map(|s| s.id as usize + 1).max()?;
        Some(Self {
            time: TimestampMillisecondArray::from(times),
            value: Float64Array::from(values),
            codes: UInt32Array::from(codes),
            series,
            fields,
            sorted,
            built: Mutex::default(),
            time_bounds_ms,
            series_ids_end,
        })
    }

    /// `samples`, in order, with their fields; `None` when there is none.
    fn from_samples(samples: &[&RawSample]) -> Option<Self> {
        let names: BTreeSet<&'static str> = samples
            .iter()
            .flat_map(|s| s.fields.iter().map(|(name, _)| *name))
            .collect();
        let mut chunk = Self::new(samples.iter().map(|s| (s.labels, s.timestamp_ms, s.value)))?;
        chunk.fields = names
            .into_iter()
            .map(|name| {
                let mut column = TextBuilder::default();
                for sample in samples {
                    column.push(field_text(&sample.fields, name));
                }
                (name, column.finish())
            })
            .collect();
        Some(chunk)
    }

    /// The chunks' rows as one chunk: in order for chunks without fields;
    /// with fields, sorted by series (id), then time, ties in order, each
    /// field's dictionary rebuilt over the rows' values.
    fn compacted(chunks: &[Arc<Chunk>]) -> Option<Self> {
        if chunks.iter().all(|chunk| chunk.fields.is_empty()) {
            return Self::new(chunks.iter().flat_map(|chunk| chunk.rows()));
        }
        let mut rows: Vec<(u32, u32)> = chunks
            .iter()
            .enumerate()
            .flat_map(|(c, chunk)| (0..chunk.len() as u32).map(move |r| (c as u32, r)))
            .collect();
        let series_of = |&(c, r): &(u32, u32)| {
            let chunk = &chunks[c as usize];
            chunk.series[chunk.codes.value(r as usize) as usize]
        };
        let time_of = |&(c, r): &(u32, u32)| chunks[c as usize].time.value(r as usize);
        rows.sort_by_key(|row| (series_of(row).id, time_of(row)));
        let mut chunk = Self::new(rows.iter().map(|row| {
            (
                series_of(row),
                time_of(row),
                chunks[row.0 as usize].value.value(row.1 as usize),
            )
        }))?;
        let names: BTreeSet<&'static str> = chunks
            .iter()
            .flat_map(|chunk| chunk.fields.iter().map(|(name, _)| *name))
            .collect();
        chunk.fields = names
            .into_iter()
            .map(|name| {
                let sources: Vec<Option<&TextColumn>> =
                    chunks.iter().map(|chunk| chunk.field(name)).collect();
                let mut column = TextBuilder::default();
                for &(c, r) in &rows {
                    column.push(sources[c as usize].map_or("", |f| text_at(f, r as usize)));
                }
                (name, column.finish())
            })
            .collect();
        chunk.sorted = true;
        Some(chunk)
    }

    fn rows(&self) -> impl Iterator<Item = (&'static Series, i64, f64)> + '_ {
        self.codes
            .values()
            .iter()
            .zip(self.time.values().iter())
            .zip(self.value.values().iter())
            .map(|((&code, &time), &value)| (self.series[code as usize], time, value))
    }

    fn len(&self) -> usize {
        self.time.len()
    }

    fn field(&self, name: &str) -> Option<&TextColumn> {
        self.fields
            .iter()
            .find(|(field, _)| *field == name)
            .map(|(_, column)| column)
    }

    fn bytes(&self) -> usize {
        let built: usize = self
            .built
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(
                |column| match column.as_any().downcast_ref::<TextColumn>() {
                    // The series identity column's keys are `codes`,
                    // counted once; a label column has its own keys.
                    Some(dictionary)
                        if dictionary
                            .keys()
                            .values()
                            .inner()
                            .ptr_eq(self.codes.values().inner()) =>
                    {
                        dictionary.values().get_array_memory_size()
                    }
                    _ => column.get_array_memory_size(),
                },
            )
            .sum();
        self.time.get_array_memory_size()
            + self.value.get_array_memory_size()
            + self.codes.get_array_memory_size()
            + self
                .fields
                .iter()
                .map(|(_, column)| column.get_array_memory_size())
                .sum::<usize>()
            + built
            + self.series.len() * std::mem::size_of::<&Series>()
    }

    /// The rows `rows` (ascending), as a chunk; `None` for none. Fields
    /// keep their dictionaries.
    fn take(&self, rows: &[u32]) -> Option<Self> {
        const DROPPED: u32 = u32::MAX;
        let mut new_code = vec![DROPPED; self.series.len()];
        let mut series = Vec::new();
        let (mut times, mut values, mut codes) = (
            Vec::with_capacity(rows.len()),
            Vec::with_capacity(rows.len()),
            Vec::with_capacity(rows.len()),
        );
        for &row in rows {
            let row = row as usize;
            let old = self.codes.value(row) as usize;
            if new_code[old] == DROPPED {
                new_code[old] = series.len() as u32;
                series.push(self.series[old]);
            }
            codes.push(new_code[old]);
            times.push(self.time.value(row));
            values.push(self.value.value(row));
        }
        let fields = self
            .fields
            .iter()
            .map(|(name, column)| {
                let keys = column.keys().values();
                let taken = UInt32Array::from_iter_values(rows.iter().map(|&r| keys[r as usize]));
                (*name, DictionaryArray::new(taken, column.values().clone()))
            })
            .collect();
        Self::from_parts(times, values, codes, series, fields, self.sorted)
    }

    /// The rows in `(start, end]`; the chunk itself when all are.
    fn in_range(self: &Arc<Self>, (start, end): (i64, i64)) -> Option<Arc<Self>> {
        let (oldest, newest) = self.time_bounds_ms;
        if start < oldest && newest <= end {
            return Some(self.clone());
        }
        if newest <= start || end < oldest {
            return None;
        }
        let rows: Vec<u32> = (0..self.len() as u32)
            .filter(|&r| {
                let t = self.time.value(r as usize);
                start < t && t <= end
            })
            .collect();
        self.take(&rows).map(Arc::new)
    }

    /// The rows of the series in `partition`, in order: the chunk itself
    /// when every series is, `None` when none is.
    fn in_partition(self: &Arc<Self>, partition: SeriesPartition) -> Option<Arc<Self>> {
        self.select(|series| partition.holds(series.id))
    }

    /// The rows of the series `keep` holds, in order: the chunk itself
    /// when it holds every series, `None` (no row touched) when it holds
    /// none. `keep` is asked once per series of the chunk.
    fn select(self: &Arc<Self>, mut keep: impl FnMut(&Series) -> bool) -> Option<Arc<Self>> {
        let kept: Vec<bool> = self.series.iter().map(|series| keep(series)).collect();
        self.cut(&kept, &[])
    }

    /// The rows a label selection keeps: of the series it selects by their
    /// labels (`verdicts`), and, for a restricted label that is a field of
    /// this chunk, whose field value it allows (the allowed dictionary
    /// entries found once per chunk; a chunk allowing none is skipped
    /// without touching its rows).
    fn select_by(self: &Arc<Self>, verdicts: &SeriesVerdicts) -> Option<Arc<Self>> {
        let mut allowed_entries: Vec<(usize, Vec<bool>)> = Vec::new();
        for (label, values) in verdicts.selection.restrictions() {
            let Some(index) = self
                .fields
                .iter()
                .position(|(name, _)| *name == label.as_str())
            else {
                continue;
            };
            let texts = self.fields[index]
                .1
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("text columns are dictionaries over strings");
            let allowed: Vec<bool> = (0..texts.len())
                .map(|entry| values.contains(texts.value(entry)))
                .collect();
            if !allowed.iter().any(|&a| a) {
                return None;
            }
            allowed_entries.push((index, allowed));
        }
        let fields = verdicts.field_mask(|label| self.field(label).is_some());
        let kept: Vec<bool> = self
            .series
            .iter()
            .map(|series| verdicts.keeps(series, fields))
            .collect();
        self.cut(&kept, &allowed_entries)
    }

    /// The rows of the series `kept` keeps (by code) whose fields hold an
    /// allowed entry in each of `allowed_entries` (field index, allowed
    /// dictionary entries): the chunk itself when that is every row.
    fn cut(
        self: &Arc<Self>,
        kept: &[bool],
        allowed_entries: &[(usize, Vec<bool>)],
    ) -> Option<Arc<Self>> {
        if !kept.iter().any(|&k| k) {
            return None;
        }
        if allowed_entries.is_empty() && kept.iter().all(|&k| k) {
            return Some(self.clone());
        }
        let codes = self.codes.values();
        let field_keys: Vec<(&[u32], &[bool])> = allowed_entries
            .iter()
            .map(|(index, allowed)| (&self.fields[*index].1.keys().values()[..], &allowed[..]))
            .collect();
        let rows: Vec<u32> = (0..self.len())
            .filter(|&r| {
                kept[codes[r] as usize]
                    && field_keys
                        .iter()
                        .all(|(keys, allowed)| allowed[keys[r] as usize])
            })
            .map(|r| r as u32)
            .collect();
        if rows.len() == self.len() {
            return Some(self.clone());
        }
        self.take(&rows).map(Arc::new)
    }

    /// The label `name` of each row, as a dictionary over the label's
    /// distinct values in this chunk (in order of first appearance; `''`
    /// for a series without the label): one entry per value, not per
    /// series, found through the series' value ids, so many series sharing
    /// a value (a `service` over its nodes) cost one entry, and readers
    /// grouping by the label look up each value once.
    fn label_column(&self, name: &str) -> TextColumn {
        const MISSING: u32 = u32::MAX;
        let name = crate::series_ids::intern_name(name);
        let mut entry_of_value: ahash::HashMap<u32, u32> = ahash::HashMap::default();
        let mut texts: Vec<&str> = Vec::new();
        let entry_of_code: Vec<u32> = self
            .series
            .iter()
            .map(|series| {
                let value = series.value_id(name).unwrap_or(MISSING);
                *entry_of_value.entry(value).or_insert_with(|| {
                    texts.push(series.get(name).map_or("", String::as_str));
                    texts.len() as u32 - 1
                })
            })
            .collect();
        let keys: Vec<u32> = self
            .codes
            .values()
            .iter()
            .map(|&code| entry_of_code[code as usize])
            .collect();
        DictionaryArray::new(
            UInt32Array::from(keys),
            Arc::new(StringArray::from_iter_values(texts)),
        )
    }

    fn column(&self, kind: &ColumnKind) -> Result<ArrayRef, Error> {
        let label = match kind {
            ColumnKind::Time => return Ok(Arc::new(self.time.clone())),
            ColumnKind::Value => return Ok(Arc::new(self.value.clone())),
            ColumnKind::Label(name) => match self.field(name) {
                Some(field) => return Ok(Arc::new(field.clone())),
                None => Some(name),
            },
            ColumnKind::SeriesIdentity => None,
        };
        let mut built = self.built.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(column) = built.get(kind) {
            return Ok(column.clone());
        }
        let column: ArrayRef = match label {
            Some(name) => Arc::new(self.label_column(name)),
            // One entry per series.
            None => Arc::new(
                DictionaryArray::try_new(
                    self.codes.clone(),
                    Arc::new(StringArray::from_iter_values(
                        self.series.iter().map(|s| &*s.identity),
                    )),
                )
                .map_err(|e| Error::Invalid(e.to_string()))?,
            ),
        };
        built.insert(kind.clone(), column.clone());
        Ok(column)
    }
}

/// The samples of one pane `(end - width, end]` of a metric, as chunks.
type Pane = Vec<Arc<Chunk>>;

/// One metric's samples.
#[derive(Debug, Clone, Default)]
struct MetricPanes {
    /// Panes by end.
    panes: BTreeMap<i64, Pane>,
    /// Samples at or before this are evicted: a read never returns them,
    /// though the oldest pane kept may still hold some.
    evicted_through_ms: Option<i64>,
}

/// The raw samples of each metric the plan scans, columnar, by pane: the
/// panes `(end - width, end]` with `end` on multiples of `pane_width_ms`.
/// Cloning shares every chunk.
#[derive(Debug, Clone)]
pub struct RawData {
    pane_width_ms: i64,
    by_metric: HashMap<String, MetricPanes>,
}

impl RawData {
    /// Keeps the samples of `metrics` from now on, in panes of
    /// `pane_width_ms`; samples of any other metric are not stored
    /// ([`Self::reads`]).
    pub fn for_metrics<'a>(
        metrics: impl IntoIterator<Item = &'a String>,
        pane_width_ms: i64,
    ) -> Self {
        Self {
            pane_width_ms,
            by_metric: metrics
                .into_iter()
                .map(|metric| (metric.clone(), MetricPanes::default()))
                .collect(),
        }
    }

    /// Whether some `Scan` reads `metric`.
    pub fn reads(&self, metric: &str) -> bool {
        self.by_metric.contains_key(metric)
    }

    /// Appends `samples`, in order, as one chunk per metric and pane;
    /// samples of a metric no `Scan` reads are not stored.
    pub fn append(&mut self, samples: &[RawSample]) {
        let mut by_pane: BTreeMap<(&str, i64), Vec<&RawSample>> = BTreeMap::new();
        // A request's samples come in runs of one metric and pane: a run
        // collects into one list, found in the map once per run.
        let mut run: Option<((&str, i64), Vec<&RawSample>)> = None;
        for sample in samples {
            let key = (
                &*sample.labels.metric,
                window_end(sample.timestamp_ms, self.pane_width_ms),
            );
            match &mut run {
                Some((run_key, rows))
                    if std::ptr::eq(run_key.0, key.0) && run_key.1 == key.1 || *run_key == key =>
                {
                    rows.push(sample)
                }
                _ => {
                    if let Some((run_key, rows)) = run.take() {
                        by_pane.entry(run_key).or_default().extend(rows);
                    }
                    run = Some((key, vec![sample]));
                }
            }
        }
        if let Some((run_key, rows)) = run {
            by_pane.entry(run_key).or_default().extend(rows);
        }
        for ((metric, pane_end), rows) in by_pane {
            let Some(metric) = self.by_metric.get_mut(metric) else {
                continue;
            };
            let chunk = Chunk::from_samples(&rows);
            metric
                .panes
                .entry(pane_end)
                .or_default()
                .extend(chunk.map(Arc::new));
        }
    }

    /// Compacts each pane ending at or before `watermark_ms` into one chunk:
    /// no more samples are expected for it (a late one adds a chunk, which
    /// the next call compacts).
    /// Whether it compacted any pane.
    pub fn seal_through(&mut self, watermark_ms: i64) -> bool {
        let mut compacted_any = false;
        for metric in self.by_metric.values_mut() {
            for (_, pane) in metric.panes.range_mut(..=watermark_ms) {
                let unsorted = |chunk: &Arc<Chunk>| !chunk.fields.is_empty() && !chunk.sorted;
                if pane.len() > 1 || pane.iter().any(unsorted) {
                    let compacted = Chunk::compacted(pane);
                    *pane = compacted.map(Arc::new).into_iter().collect();
                    compacted_any = true;
                }
            }
        }
        compacted_any
    }

    /// Evicts `metric`'s samples at or before `oldest_kept_ms`: no read
    /// returns them, and the panes ending at or before it are dropped.
    pub fn evict_through(&mut self, metric: &str, oldest_kept_ms: i64) {
        if let Some(metric) = self.by_metric.get_mut(metric) {
            metric.panes = metric.panes.split_off(&oldest_kept_ms.saturating_add(1));
            metric.evicted_through_ms = metric.evicted_through_ms.max(Some(oldest_kept_ms));
        }
    }

    fn chunks(&self) -> impl Iterator<Item = &Arc<Chunk>> {
        self.by_metric
            .values()
            .flat_map(|metric| metric.panes.values())
            .flatten()
    }

    /// Panes held, over every metric.
    pub fn panes(&self) -> usize {
        self.by_metric.values().map(|m| m.panes.len()).sum()
    }

    /// Samples held, over every metric.
    pub fn len(&self) -> usize {
        self.chunks().map(|chunk| chunk.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes of the samples held.
    pub fn bytes(&self) -> usize {
        self.chunks().map(|chunk| chunk.bytes()).sum()
    }

    /// `metric`'s samples in `time_range_ms` (`(start, end]`, every sample
    /// when `None`) as batches of `request`'s schema: one per chunk of the
    /// panes overlapping the range, the open pane's included. A chunk read
    /// whole is converted once per `reads` and shared by its later reads.
    pub(crate) fn read(
        &self,
        metric: &str,
        request: &RawDataRequest,
        reads: Option<&RawReads>,
        partition: Option<&PartitionReads>,
    ) -> Result<RawRead, Error> {
        self.read_with(metric, request, reads, partition, 1)
    }

    /// [`Self::read`] with its chunks converted on up to `parallelism`
    /// worker-pool threads: the same batches in the same order (spec
    /// `parallel-query-exec`, I6): the chunks split into runs of
    /// consecutive chunks, which share the series judged so far.
    pub(crate) fn read_with(
        &self,
        metric: &str,
        request: &RawDataRequest,
        reads: Option<&RawReads>,
        partition: Option<&PartitionReads>,
        parallelism: usize,
    ) -> Result<RawRead, Error> {
        let columns = column_kinds(metric, request)?;
        let Some(metric_data) = self.by_metric.get(metric) else {
            return Ok(RawRead::default());
        };
        // A range starting before the evicted samples cannot be read whole:
        // the read fails, as a missing view window does. A read of every
        // sample returns the kept ones.
        let evicted_through = metric_data.evicted_through_ms.unwrap_or(i64::MIN);
        let (start, end) = request.time_range_ms.unwrap_or((evicted_through, i64::MAX));
        if start < evicted_through {
            return Err(Error::Invalid(format!(
                "the raw samples of {metric} at or before {evicted_through} are evicted, so ({start}, {end}] cannot be read whole"
            )));
        }
        if start >= end {
            return Ok(RawRead::default());
        }
        // Pane `(e - w, e]` overlaps `(start, end]` when
        // `start < e < end + w`.
        let panes = metric_data.panes.range((
            Bound::Excluded(start),
            Bound::Excluded(end.saturating_add(self.pane_width_ms)),
        ));
        // The series the `Scan`'s label predicates select; `None`: every
        // series.
        let selection =
            LabelSelection::from_predicates(request.schema, request.predicates).map(Arc::new);
        let convert = |chunk: &Chunk| -> Result<Batch, Error> {
            if let Some(reads) = reads {
                reads.conversions.fetch_add(1, Ordering::Relaxed);
            }
            let columns = columns
                .iter()
                .map(|kind| chunk.column(kind).map(BatchColumn::Plain))
                .collect::<Result<Vec<_>, Error>>()?;
            Batch::try_from_columns(request.schema.clone(), columns)
        };
        // The stored chunk read whole, converted once per `reads`.
        let whole = |stored: &Arc<Chunk>| match reads {
            Some(reads) => reads.get_or_convert(stored, request.schema, || convert(stored)),
            None => convert(stored),
        };
        // One stored chunk's rows in the range (and partition) and its
        // batch of the selected rows, judging series with `verdicts`.
        let read_chunk = |stored: &Arc<Chunk>,
                          verdicts: Option<&SeriesVerdicts>|
         -> Result<(u64, Option<Batch>), Error> {
            let Some(chunk) = stored.in_range((start, end)) else {
                return Ok((0, None));
            };
            let Some(chunk) = (match partition {
                Some(partition) if Arc::ptr_eq(stored, &chunk) => partition.chunk(stored),
                Some(partition) => chunk.in_partition(partition.partition),
                None => Some(chunk),
            }) else {
                return Ok((0, None));
            };
            let rows = chunk.len() as u64;
            let is_whole = Arc::ptr_eq(stored, &chunk);
            let batch = match (verdicts, reads) {
                (None, _) if is_whole => Some(whole(stored)?),
                (None, _) => Some(convert(&chunk)?),
                // A stored chunk's selected rows, cut and converted once per
                // `reads` and selection.
                (Some(verdicts), Some(reads)) if is_whole => {
                    reads.get_or_select(stored, request.schema, &verdicts.selection, || {
                        match stored.select_by(verdicts) {
                            None => Ok(None),
                            Some(cut) if Arc::ptr_eq(&cut, stored) => whole(stored).map(Some),
                            Some(cut) => convert(&cut).map(Some),
                        }
                    })?
                }
                (Some(verdicts), _) => match chunk.select_by(verdicts) {
                    None => None,
                    Some(cut) if Arc::ptr_eq(&cut, stored) => Some(whole(stored)?),
                    Some(cut) => Some(convert(&cut)?),
                },
            };
            Ok((rows, batch))
        };
        let stored: Vec<&Arc<Chunk>> = panes.flat_map(|(_, pane)| pane).collect();
        let ids_end = stored.iter().map(|chunk| chunk.series_ids_end).max();
        let verdicts = selection.map(|s| SeriesVerdicts::new(s, ids_end.unwrap_or(0)));
        // A run of consecutive chunks.
        let read_run = |run: &[&Arc<Chunk>]| -> Result<(u64, Vec<Batch>), Error> {
            let mut rows_in_time_range = 0;
            let mut batches = Vec::with_capacity(run.len());
            for stored in run {
                let (rows, batch) = read_chunk(stored, verdicts.as_ref())?;
                rows_in_time_range += rows;
                batches.extend(batch);
            }
            Ok((rows_in_time_range, batches))
        };
        // With a parallelism above 1, the chunks split into that many runs
        // of consecutive chunks, read on the worker pool and joined in
        // order: the batches are the one-thread read's, in its order.
        let runs = parallelism.clamp(1, stored.len().max(1));
        let (batches, rows_in_time_range, chunk_tasks) = if runs > 1 {
            use rayon::prelude::*;
            let per_run = stored.len().div_ceil(runs);
            let read = stored
                .par_chunks(per_run)
                .map(|run| {
                    let started = crate::metrics::thread_cpu_ns();
                    read_run(run).map(|read| (read, crate::metrics::thread_cpu_ns() - started))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            // The runs' conversion on the worker threads counts as this
            // read's CPU, on the thread that waited for it.
            crate::metrics::add_offloaded_cpu_ns(read.iter().map(|(_, ns)| ns).sum());
            let tasks = read.len();
            let mut batches = Vec::new();
            let mut rows_in_time_range = 0;
            for ((rows, run_batches), _) in read {
                rows_in_time_range += rows;
                batches.extend(run_batches);
            }
            (batches, rows_in_time_range, tasks)
        } else {
            let (rows_in_time_range, batches) = read_run(&stored)?;
            (batches, rows_in_time_range, 0)
        };
        Ok(RawRead {
            batches,
            rows_in_time_range,
            chunk_tasks,
        })
    }
}

/// Each series' verdict under one label selection, by series id (dense):
/// a series is judged once per read of a shard, however many chunks hold
/// it and threads read them. Two threads may judge a series at the same
/// time; they store the same verdict.
struct SeriesVerdicts {
    selection: Arc<LabelSelection>,
    /// Each restricted label's name ([`crate::series_ids::intern_name`])
    /// and the ids of the values it may take, in the selection's order: a
    /// series is judged by its value ids, without reading its texts.
    allowed: Vec<(&'static str, ahash::HashSet<u32>)>,
    /// Above the id of every series the read may judge.
    series_ids_end: usize,
    /// By series id: 0 not judged yet, 1 selected, 2 not, 3 selected if
    /// the chunk holds as fields the restricted labels the series lacks.
    /// Allocated when the first series is judged: a read of cut chunks from
    /// the read cache judges none.
    by_id: OnceLock<Vec<AtomicU8>>,
    /// By series id, for verdict 3: the restricted labels it lacks, one bit
    /// per label in the selection's order.
    lacks_by_id: OnceLock<Vec<AtomicU64>>,
}

impl SeriesVerdicts {
    /// For a read of chunks that exist already, whose series ids are below
    /// `series_ids_end`: every value of their series has its id.
    fn new(selection: Arc<LabelSelection>, series_ids_end: usize) -> Self {
        let allowed = selection
            .restrictions()
            .iter()
            .map(|(label, values)| {
                let label = crate::series_ids::intern_name(label);
                (label, crate::series_ids::value_ids_of(values))
            })
            .collect();
        Self {
            selection,
            allowed,
            series_ids_end,
            by_id: OnceLock::new(),
            lacks_by_id: OnceLock::new(),
        }
    }

    /// The restricted labels (one bit each, in the selection's order) that
    /// `is_field` says a chunk holds as fields; judged once per chunk.
    fn field_mask(&self, is_field: impl Fn(&str) -> bool) -> u64 {
        self.allowed
            .iter()
            .enumerate()
            .map(|(index, (label, _))| u64::from(is_field(label)) << index)
            .sum()
    }

    /// Whether `series` holds one of the allowed values of every
    /// restricted label, a label it lacks passing when the chunk holds it
    /// as a field (`fields`: [`Self::field_mask`]; its rows are then judged
    /// by value). Per chunk only a judged series' lacking labels are checked
    /// against `fields`.
    fn keeps(&self, series: &Series, fields: u64) -> bool {
        let id = series.id as usize;
        // `Acquire` pairs with the `Release` below: a thread that reads
        // verdict 3 also reads the labels stored with it.
        let by_id = allocated(&self.by_id, self.series_ids_end);
        let lacks_by_id = || allocated(&self.lacks_by_id, self.series_ids_end);
        let mut verdict = by_id[id].load(Ordering::Acquire);
        if verdict == 0 {
            let mut lacks: u64 = 0;
            let mut holds = true;
            for (index, (label, values)) in self.allowed.iter().enumerate() {
                match series.value_id(label) {
                    Some(value) => holds &= values.contains(&value),
                    None => lacks |= 1 << index,
                }
            }
            verdict = match (holds, lacks != 0) {
                (false, _) => 2,
                (true, false) => 1,
                (true, true) => {
                    lacks_by_id()[id].store(lacks, Ordering::Relaxed);
                    3
                }
            };
            by_id[id].store(verdict, Ordering::Release);
        }
        match verdict {
            1 => true,
            2 => false,
            _ => lacks_by_id()[id].load(Ordering::Relaxed) & !fields == 0,
        }
    }
}

/// `array`, `len` zeros if this is its first use.
fn allocated<T: Default>(array: &OnceLock<Vec<T>>, len: usize) -> &[T] {
    array.get_or_init(|| std::iter::repeat_with(T::default).take(len).collect())
}

/// One raw read's batches, and the rows of the read's series in its time
/// range before the `Scan`'s label predicates selected some
/// ([`crate::label_selection`]): without a recognized predicate, the rows
/// returned.
#[derive(Debug, Default)]
pub(crate) struct RawRead {
    pub batches: Vec<Batch>,
    pub rows_in_time_range: u64,
    /// Chunks the read converted on the worker pool (0: read on the
    /// calling thread).
    pub chunk_tasks: usize,
}

/// Rows of the raw reads of some runs (the query runs: `/metrics`):
/// how many were in the reads' time ranges, and how many the reads
/// returned after label predicate pushdown.
#[derive(Debug, Default)]
pub struct RawReadCounts {
    pub reads: AtomicU64,
    pub rows_in_time_range: AtomicU64,
    pub rows_returned: AtomicU64,
}

/// One of `count` disjoint parts of the series, by series id: a window's
/// ingestion run split by series reads one part per run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeriesPartition {
    pub index: u32,
    pub count: u32,
}

impl SeriesPartition {
    fn holds(&self, series_id: u32) -> bool {
        series_id % self.count == self.index
    }
}

/// One run's part of the series and the stored chunks it has cut to that
/// part, so the run's scans filter each chunk (and build its series
/// identities) once, as a whole run reads each chunk's cached ones.
pub(crate) struct PartitionReads {
    partition: SeriesPartition,
    /// By chunk address; each entry holds the chunk, so its address is not
    /// reused while it is kept.
    chunks: Mutex<ahash::HashMap<usize, CutChunk>>,
}

/// A stored chunk and its rows of one part of the series (`None`: none).
type CutChunk = (Arc<Chunk>, Option<Arc<Chunk>>);

impl PartitionReads {
    pub(crate) fn new(partition: SeriesPartition) -> Self {
        Self {
            partition,
            chunks: Mutex::default(),
        }
    }

    fn chunk(&self, stored: &Arc<Chunk>) -> Option<Arc<Chunk>> {
        let key = Arc::as_ptr(stored) as usize;
        let mut chunks = self.chunks.lock().unwrap_or_else(|e| e.into_inner());
        chunks
            .entry(key)
            .or_insert_with(|| (stored.clone(), stored.in_partition(self.partition)))
            .1
            .clone()
    }
}

/// Raw-data chunks already converted to batches, for the evaluations of
/// one range request: every step reads the same snapshot, and a chunk read
/// whole by several steps is converted once (its label columns built,
/// its series identities attached) rather than once per step.
pub struct RawReads {
    /// By chunk and request schema, in shards by chunk so the query
    /// workers rarely wait for each other; each entry holds the chunk and
    /// the schema, so their addresses are not reused while it is kept.
    shards: Vec<Mutex<ConvertedChunks>>,
    /// A stored chunk's rows of the series a label selection selects, by
    /// chunk, request schema and selection, sharded as `shards`: `None`
    /// when it holds none of them. Never mixed with whole conversions.
    selected: Vec<Mutex<SelectedChunks>>,
    /// Chunks (whole or cut) converted to batches.
    conversions: AtomicU64,
}

type ConvertedChunks = ahash::HashMap<(usize, usize), (Arc<Chunk>, SchemaRef, Batch)>;

type SelectedChunks =
    ahash::HashMap<(usize, usize, Arc<LabelSelection>), (Arc<Chunk>, SchemaRef, Option<Batch>)>;

impl Default for RawReads {
    fn default() -> Self {
        Self {
            shards: (0..64).map(|_| Mutex::default()).collect(),
            selected: (0..64).map(|_| Mutex::default()).collect(),
            conversions: AtomicU64::new(0),
        }
    }
}

impl RawReads {
    /// `chunk`'s rows of the series `selection` selects, converted by
    /// `cut` on the first read.
    fn get_or_select(
        &self,
        chunk: &Arc<Chunk>,
        schema: &SchemaRef,
        selection: &Arc<LabelSelection>,
        cut: impl FnOnce() -> Result<Option<Batch>, Error>,
    ) -> Result<Option<Batch>, Error> {
        let key = (
            Arc::as_ptr(chunk) as usize,
            Arc::as_ptr(schema) as usize,
            selection.clone(),
        );
        let shard = &self.selected[(key.0 >> 4) % self.selected.len()];
        if let Some((_, _, batch)) = shard.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
            return Ok(batch.clone());
        }
        let batch = cut()?;
        Ok(shard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_insert_with(|| (chunk.clone(), schema.clone(), batch))
            .2
            .clone())
    }

    fn get_or_convert(
        &self,
        chunk: &Arc<Chunk>,
        schema: &SchemaRef,
        convert: impl FnOnce() -> Result<Batch, Error>,
    ) -> Result<Batch, Error> {
        let key = (Arc::as_ptr(chunk) as usize, Arc::as_ptr(schema) as usize);
        // Chunks are at least 8-byte aligned: shard by the bits above.
        let shard = &self.shards[(key.0 >> 4) % self.shards.len()];
        if let Some((_, _, batch)) = shard.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
            return Ok(batch.clone());
        }
        // Converted outside the lock; a step converting the same chunk at
        // the same time keeps the first batch stored.
        let batch = convert()?;
        Ok(shard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_insert_with(|| (chunk.clone(), schema.clone(), batch))
            .2
            .clone())
    }
}

/// The metric whose series hold a scan's rows: a time series' metric, or
/// a SQL table's name. A table's rows are the samples of the series named
/// after it (`__name__`), its text columns their labels, its time column
/// their time and its `value` column their value.
pub(crate) fn stored_series(source: &Source) -> &str {
    match source {
        Source::TimeSeries { metric } => metric,
        Source::Table { table_ref } => table_ref,
    }
}

/// What one column of a time series table holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ColumnKind {
    Time,
    Value,
    /// The canonical JSON of every label, `__name__` included.
    SeriesIdentity,
    /// One label's value, empty when the series lacks it; a keyed
    /// table's field when the chunk holds one of that name.
    Label(String),
}

/// What each column of `request`'s schema holds.
fn column_kinds(metric: &str, request: &RawDataRequest) -> Result<Vec<ColumnKind>, Error> {
    request
        .schema
        .fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if Some(index) == request.schema.time_index {
                Ok(ColumnKind::Time)
            } else if field.name == PROMQL_SERIES_IDENTITY {
                Ok(ColumnKind::SeriesIdentity)
            } else if field.name == "value"
                && field.dtype == FieldDataType::Plain(DataType::Float64)
            {
                Ok(ColumnKind::Value)
            } else if field.dtype == FieldDataType::Plain(DataType::Utf8) {
                Ok(ColumnKind::Label(field.name.clone()))
            } else {
                Err(Error::Invalid(format!(
                    "time series {metric} has no column {} of type {:?}",
                    field.name, field.dtype
                )))
            }
        })
        .collect()
}

/// The raw data of every ingest shard: each shard holds the samples of
/// its series; a read takes the union.
pub type RawShards = Arc<Vec<Arc<RawData>>>;

/// What one run reads: the store as it was when the run started. It
/// records the first view or raw read that found its rows missing (a view
/// window not stored, raw samples evicted), which says the query cannot be
/// answered from what is stored (rather than that it failed).
pub struct RunStore {
    raw_data: RawShards,
    views: Arc<ViewStore>,
    /// Chunks converted by the other evaluations of the same range request.
    raw_reads: Option<Arc<RawReads>>,
    /// The series the run reads raw samples of; `None`: every series.
    partition: Option<PartitionReads>,
    /// The query-time results the run reads, by node: each computed for
    /// the run's evaluation time before the run starts and held by the run.
    query_time_results: HashMap<PhysicalASAPNodeId, Arc<Vec<Batch>>>,
    missing_rows: Mutex<Option<String>>,
    /// Whether raw reads select series by the `Scan`'s label predicates
    /// ([`crate::label_selection`]); `false` reads every series.
    label_pushdown: bool,
    /// Where the run counts its raw reads' rows.
    raw_read_counts: Option<Arc<RawReadCounts>>,
    /// Worker-pool threads a raw read may use: its ingest shards are read
    /// on the pool, and each shard's chunks in runs, `parallelism / shards`
    /// per shard (the batches keep the shard and chunk order); 1 reads on
    /// the calling thread.
    read_parallelism: usize,
}

impl RunStore {
    pub fn new(raw_data: RawShards, views: Arc<ViewStore>) -> Self {
        Self::with_query_time_results(raw_data, views, None, HashMap::new())
    }

    /// A run reading `query_time_results` besides the views and raw data,
    /// sharing converted raw chunks through `raw_reads`.
    pub fn with_query_time_results(
        raw_data: RawShards,
        views: Arc<ViewStore>,
        raw_reads: Option<Arc<RawReads>>,
        query_time_results: HashMap<PhysicalASAPNodeId, Arc<Vec<Batch>>>,
    ) -> Self {
        Self {
            raw_data,
            views,
            raw_reads,
            partition: None,
            query_time_results,
            missing_rows: Mutex::new(None),
            label_pushdown: true,
            raw_read_counts: None,
            read_parallelism: 1,
        }
    }

    /// The run reads every series, whatever the `Scan`'s label predicates
    /// (for comparison).
    pub fn without_label_pushdown(mut self) -> Self {
        self.label_pushdown = false;
        self
    }

    /// Raw reads use up to `parallelism` worker-pool threads, over the
    /// ingest shards and their chunks; the batches and their order are the
    /// same for any value.
    pub fn with_read_parallelism(mut self, parallelism: usize) -> Self {
        self.read_parallelism = parallelism.max(1);
        self
    }

    /// The run counts its raw reads' rows in `counts`.
    pub fn with_raw_read_counts(mut self, counts: Arc<RawReadCounts>) -> Self {
        self.raw_read_counts = Some(counts);
        self
    }

    /// A run reading the raw samples of `partition`'s series only.
    pub fn for_partition(
        raw_data: RawShards,
        views: Arc<ViewStore>,
        partition: Option<SeriesPartition>,
    ) -> Self {
        Self {
            partition: partition.map(PartitionReads::new),
            ..Self::new(raw_data, views)
        }
    }

    /// Why the run's first view or raw read failed, if one did.
    pub fn missing_rows(&self) -> Option<String> {
        self.missing_rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn record_missing(&self, error: &Error) {
        self.missing_rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(|| error.to_string());
    }
}

impl DataStore for RunStore {
    fn read_raw_data(
        &self,
        source: &Source,
        request: &RawDataRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let metric = stored_series(source);
        // Without pushdown the store reads by the time range only; the
        // executor applies every predicate either way.
        let unselected = RawDataRequest {
            predicates: &[],
            ..*request
        };
        let request = if self.label_pushdown {
            request
        } else {
            &unselected
        };
        // Each shard's share of the read's threads, for its chunks.
        let per_shard = (self.read_parallelism / self.raw_data.len().max(1)).max(1);
        let read_shard = |shard: &Arc<RawData>| {
            shard
                .read_with(
                    metric,
                    request,
                    self.raw_reads.as_deref(),
                    self.partition.as_ref(),
                    per_shard,
                )
                .inspect_err(|error| self.record_missing(error))
        };
        let reads: Vec<RawRead> = if self.read_parallelism > 1 && self.raw_data.len() > 1 {
            use rayon::prelude::*;
            let reads = self
                .raw_data
                .par_iter()
                .map(|shard| {
                    let start = crate::metrics::thread_cpu_ns();
                    read_shard(shard).map(|read| (read, crate::metrics::thread_cpu_ns() - start))
                })
                .collect::<Result<Vec<_>, _>>()?;
            // The shards' conversion on the worker threads counts as this
            // run's CPU, on the thread that waited for it.
            crate::metrics::add_offloaded_cpu_ns(reads.iter().map(|(_, ns)| ns).sum());
            reads.into_iter().map(|(read, _)| read).collect()
        } else {
            self.raw_data
                .iter()
                .map(read_shard)
                .collect::<Result<_, _>>()?
        };
        let mut batches = Vec::new();
        let mut rows_in_time_range = 0;
        for read in reads {
            rows_in_time_range += read.rows_in_time_range;
            batches.extend(read.batches);
        }
        if let Some(counts) = &self.raw_read_counts {
            let returned: usize = batches.iter().map(Batch::num_rows).sum();
            counts.reads.fetch_add(1, Ordering::Relaxed);
            counts
                .rows_in_time_range
                .fetch_add(rows_in_time_range, Ordering::Relaxed);
            counts
                .rows_returned
                .fetch_add(returned as u64, Ordering::Relaxed);
        }
        Ok(stream::iter(batches)
            .map(move |batch| {
                if context.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let _reservation = context.reserve(batch.memory_bytes())?;
                Ok(batch)
            })
            .boxed_local())
    }

    fn read_materialized_view(
        &self,
        view: &MaterializedView,
        request: &MaterializedViewRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        // A query-time result is the node's whole output at the run's
        // evaluation time, whatever range the request names.
        if let Some(batches) = self.query_time_results.get(&view.node_id) {
            return Ok(stream::iter(batches.iter().cloned())
                .map(move |batch| {
                    if context.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    Ok(batch)
                })
                .boxed_local());
        }
        self.views
            .read(view, request, context)
            .inspect_err(|error| self.record_missing(error))
    }
}

/// Every view's stored rows: per view, each window's `(start, end]` and
/// batches, oldest first.
#[doc(hidden)]
pub type ViewRowsByView = BTreeMap<PhysicalASAPNodeId, Vec<((i64, i64), Vec<Batch>)>>;

/// The end at or before which `view`'s windows are past its retention,
/// counted back from the window ending at `newest_end`.
pub(crate) fn oldest_kept_end(view: &MaterializedView, newest_end: i64) -> i64 {
    newest_end.saturating_sub(crate::ingestion::millis(view.retention_ms()))
}

/// Rows stored for one view: one entry per appended window, oldest first.
type ViewRows = Vec<ViewWindow>;

/// One window of a view's rows: the `(start, end]` they cover and where
/// the rows are.
#[derive(Clone)]
struct ViewWindow {
    time_range_ms: (i64, i64),
    slot: Arc<WindowSlot>,
}

#[cfg(test)]
impl ViewWindow {
    /// The window's batches, for tests: it must be in memory.
    fn batches(&self) -> Arc<Vec<Batch>> {
        self.slot.batches().unwrap()
    }
}

/// The cold tier's shared parts (docs/design/tiered-view-storage.md): the
/// window cache, how cold windows are read, and what the tier counts.
pub struct ViewTier {
    pub cache: WindowCache,
    pub read: ViewRead,
    /// For tests: each cold decode waits this long first.
    pub decode_delay: std::time::Duration,
    /// Bytes of windows committed and not yet written to a file.
    pub pending_bytes: AtomicU64,
    /// Bytes of windows that cannot be written, kept in memory.
    pub pinned_bytes: AtomicU64,
    /// Cold windows decoded, and the file bytes they read.
    pub cold_reads: AtomicU64,
    pub cold_read_bytes: AtomicU64,
    /// Decoding cold windows (`phase="view_decode"`).
    pub decode: PhaseStats,
}

impl ViewTier {
    pub fn new(cache: WindowCache, read: ViewRead, decode_delay: std::time::Duration) -> Self {
        Self {
            cache,
            read,
            decode_delay,
            pending_bytes: AtomicU64::new(0),
            pinned_bytes: AtomicU64::new(0),
            cold_reads: AtomicU64::new(0),
            cold_read_bytes: AtomicU64::new(0),
            decode: PhaseStats::default(),
        }
    }
}

/// Where a committed window's rows are.
enum SlotState {
    /// Committed, not yet written to a file: in memory.
    Pending(Arc<Vec<Batch>>),
    /// Written: its fragment in a segment, decoded on read unless cached.
    Stored(WindowLocation),
    /// Cannot be written (no encoding, a write error, or persistence off):
    /// in memory for as long as the window is kept.
    Pinned(Arc<Vec<Batch>>),
}

/// One view's stored window, shared by every snapshot holding it. Its
/// state moves from `Pending` to `Stored` (or `Pinned`) once its persist
/// thread has written it, without the view store changing.
pub struct WindowSlot {
    key: WindowKey,
    schema: SchemaRef,
    /// Its charge when appended ([`window_batch_bytes`]: its buffers and
    /// states, less the view's shared texts), kept although a run that
    /// later reads its states marks them held outside the run, after which
    /// [`Batch::memory_bytes`] no longer counts them.
    bytes: u64,
    /// Its state, and whether the window left the store (past retention).
    state: Mutex<(SlotState, bool)>,
    tier: Option<Arc<ViewTier>>,
}

impl WindowSlot {
    fn lock(&self) -> std::sync::MutexGuard<'_, (SlotState, bool)> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The window was written at `location`: it leaves memory unless the
    /// cache keeps it.
    pub fn stored(&self, location: WindowLocation) {
        let mut state = self.lock();
        let SlotState::Pending(batches) = &state.0 else {
            return;
        };
        let batches = batches.clone();
        let dropped = state.1;
        state.0 = SlotState::Stored(location);
        drop(state);
        if let Some(tier) = &self.tier {
            if !dropped {
                tier.pending_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
                tier.cache
                    .insert(self.key, batches, self.bytes, std::time::Instant::now());
            }
        }
    }

    /// The window cannot be written: it stays in memory.
    pub fn pin(&self) {
        let mut state = self.lock();
        let SlotState::Pending(batches) = &state.0 else {
            return;
        };
        state.0 = SlotState::Pinned(batches.clone());
        if let (Some(tier), false) = (&self.tier, state.1) {
            tier.pending_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
            tier.pinned_bytes.fetch_add(self.bytes, Ordering::Relaxed);
        }
    }

    /// The window left the store (past retention): it is no longer counted
    /// or cached; snapshots holding it still read it.
    fn left_store(&self) {
        let mut state = self.lock();
        if state.1 {
            return;
        }
        state.1 = true;
        let Some(tier) = &self.tier else {
            return;
        };
        match &state.0 {
            SlotState::Pending(_) => {
                tier.pending_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
            }
            SlotState::Pinned(_) => {
                tier.pinned_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
            }
            SlotState::Stored(_) => tier.cache.remove(self.key),
        }
    }

    /// The window's batches: from memory, the cache, or its fragment.
    fn batches(&self) -> Result<Arc<Vec<Batch>>, Error> {
        let location = match &self.lock().0 {
            SlotState::Pending(batches) | SlotState::Pinned(batches) => return Ok(batches.clone()),
            SlotState::Stored(location) => location.clone(),
        };
        let tier = self
            .tier
            .as_ref()
            .ok_or_else(|| Error::Invalid("a stored view window without a tier".into()))?;
        tier.cache
            .get_or_load(self.key, std::time::Instant::now(), || {
                if !tier.decode_delay.is_zero() {
                    std::thread::sleep(tier.decode_delay);
                }
                let timer = Timer::start();
                let (batch, state_bytes) =
                    location.read(&self.schema, tier.read).map_err(|error| {
                        Error::Invalid(format!(
                            "materialized view {} window ending {}: {error}",
                            self.key.view, self.key.end_ms
                        ))
                    })?;
                tier.decode.record(timer);
                tier.cold_reads.fetch_add(1, Ordering::Relaxed);
                tier.cold_read_bytes
                    .fetch_add(location.read_bytes(), Ordering::Relaxed);
                let bytes = (window_batch_bytes(&batch) + state_bytes) as u64;
                Ok((Arc::new(vec![batch]), bytes))
            })
    }
}

/// The texts of one text column of one view, each stored once: every
/// window's dictionary column of that view has this one values array, and
/// a window holds only its rows' keys into it. Append-only: a text stays
/// for as long as the data plane runs, as the series interner keeps its
/// series.
#[derive(Default)]
struct SharedTexts {
    code_of: HashMap<Arc<str>, u32>,
    texts: Vec<Arc<str>>,
    /// The values array the windows share, rebuilt when a text is added.
    values: Option<ArrayRef>,
}

impl SharedTexts {
    /// `column` re-keyed into the shared values; `None` when it is not a
    /// dictionary of texts.
    fn share(&mut self, column: &ArrayRef) -> Result<Option<ArrayRef>, Error> {
        let Some(dictionary) = column
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
        else {
            return Ok(None);
        };
        let Some(own_values) = dictionary.values().as_any().downcast_ref::<StringArray>() else {
            return Ok(None);
        };
        if self
            .values
            .as_ref()
            .is_some_and(|values| Arc::ptr_eq(values, dictionary.values()))
        {
            return Ok(Some(column.clone()));
        }
        // The window's own entries, mapped to shared codes once each.
        let mut added = false;
        let mut code_of_entry: Vec<Option<u32>> = vec![None; own_values.len()];
        let keys = dictionary.keys();
        let mut shared_keys = Vec::with_capacity(keys.len());
        for row in 0..keys.len() {
            if keys.is_null(row) {
                shared_keys.push(None);
                continue;
            }
            let entry = keys.value(row) as usize;
            let code = match code_of_entry[entry] {
                Some(code) => code,
                None => {
                    let text = own_values.value(entry);
                    let code = match self.code_of.get(text) {
                        Some(&code) => code,
                        None => {
                            let code = u32::try_from(self.texts.len()).map_err(|_| {
                                Error::Invalid("more than u32::MAX texts in one view".into())
                            })?;
                            let text: Arc<str> = text.into();
                            self.texts.push(text.clone());
                            self.code_of.insert(text, code);
                            added = true;
                            code
                        }
                    };
                    code_of_entry[entry] = Some(code);
                    code
                }
            };
            shared_keys.push(Some(code));
        }
        if added || self.values.is_none() {
            self.values = Some(Arc::new(StringArray::from_iter_values(
                self.texts.iter().map(|text| &**text),
            )));
        }
        let values = self.values.clone().expect("set above");
        Ok(Some(Arc::new(
            DictionaryArray::<UInt32Type>::try_new(UInt32Array::from(shared_keys), values)
                .map_err(|e| Error::Invalid(e.to_string()))?,
        )))
    }

    /// Bytes of the shared values (counted once per view column).
    fn bytes(&self) -> usize {
        self.values
            .as_ref()
            .map_or(0, |values| values.get_array_memory_size())
    }
}

/// Each materialized view's stored rows. Cloning shares every batch, so a
/// writer copies only the per-view lists when a run still reads them; the
/// shared texts are shared by every clone (only the precompute thread
/// appends).
#[derive(Default, Clone)]
pub struct ViewStore {
    by_view: BTreeMap<PhysicalASAPNodeId, ViewRows>,
    /// The cold tier, when the views are persisted; without it every
    /// window stays in memory.
    tier: Option<Arc<ViewTier>>,
    /// Per view, window part and text column index, the texts its windows
    /// share. A window split by series keeps one batch per part (the
    /// parts' series are stable across windows), and each part has its own
    /// texts: a run charges each batch it reads for its buffers, the shared
    /// values included, so one view-wide array in every part's batch would
    /// be charged once per part per window.
    texts: BTreeMap<(PhysicalASAPNodeId, usize, usize), Arc<Mutex<SharedTexts>>>,
    /// For a view another refresh group reads (a narrower level of a window
    /// chain, read by `SummaryMergeWindows`): per reader group, the end of
    /// its newest committed window. The view keeps its rows ending after
    /// the oldest of these whatever its retention: the plan sizes the
    /// retention for a reader that runs right behind it, and the precompute
    /// pool lets a group run ahead of its readers.
    readers: BTreeMap<PhysicalASAPNodeId, BTreeMap<usize, i64>>,
    /// Per view, the start of the first window ever stored. With the
    /// stream start declared, the view has no data at all before it, so a
    /// read reaching back past it answers from the rows that exist, as
    /// PromQL does over a range that starts before the first sample.
    first_start: BTreeMap<PhysicalASAPNodeId, i64>,
    /// Where the producer's stream starts, when declared: no view has data
    /// before it, so a view with no window yet reads as empty there.
    stream_start_ms: Option<i64>,
}

impl ViewStore {
    /// Declares where the producer's stream starts (see `stream_start_ms`).
    pub fn with_stream_start(mut self, stream_start_ms: Option<i64>) -> Self {
        self.stream_start_ms = stream_start_ms;
        self
    }

    /// After a restart that loaded views from files: the samples before
    /// the restart are gone, so the declared stream start no longer says
    /// where the views' data starts.
    pub fn restarted(&mut self) {
        self.stream_start_ms = None;
    }

    /// An empty store whose windows, once written, are read through `tier`.
    pub fn tiered(tier: Arc<ViewTier>) -> Self {
        Self {
            tier: Some(tier),
            ..Self::default()
        }
    }

    /// The window of `view` ending at `end_ms`, to tell it where it was
    /// written.
    pub fn slot(&self, view: PhysicalASAPNodeId, end_ms: i64) -> Option<Arc<WindowSlot>> {
        let rows = self.by_view.get(&view)?;
        let at = rows.partition_point(|window| window.time_range_ms.1 < end_ms);
        rows.get(at)
            .filter(|window| window.time_range_ms.1 == end_ms)
            .map(|window| window.slot.clone())
    }

    /// Checks that `(start, end]` is after `view`'s stored rows.
    fn check_after(&self, view: PhysicalASAPNodeId, (start, end): (i64, i64)) -> Result<(), Error> {
        if start >= end
            || self
                .by_view
                .get(&view)
                .and_then(|rows| rows.last())
                .is_some_and(|window| start < window.time_range_ms.1)
        {
            return Err(Error::Invalid(format!(
                "materialized view {view}: appended rows ({start}, {end}] are empty or not after the stored ones"
            )));
        }
        Ok(())
    }

    /// Adds `slot` covering `time_range_ms` to `view`'s rows, then drops its
    /// rows ending `view.retention_ms()` or more before it (the newest are
    /// always kept).
    fn push(&mut self, view: &MaterializedView, time_range_ms: (i64, i64), slot: WindowSlot) {
        let end = time_range_ms.1;
        self.first_start
            .entry(view.node_id)
            .or_insert(time_range_ms.0);
        let rows = self.by_view.entry(view.node_id).or_default();
        rows.push(ViewWindow {
            time_range_ms,
            slot: Arc::new(slot),
        });
        let mut oldest_kept_end = oldest_kept_end(view, end);
        if let Some(&held) = self
            .readers
            .get(&view.node_id)
            .and_then(|r| r.values().min())
        {
            oldest_kept_end = oldest_kept_end.min(held);
        }
        rows.retain(|window| {
            let row_end = window.time_range_ms.1;
            let kept = row_end > oldest_kept_end || row_end == end;
            if !kept {
                window.slot.left_store();
            }
            kept
        });
    }

    /// Adds `view`'s window covering `time_range_ms` already written at
    /// `location` (indexed at startup), read back as `schema`.
    pub fn append_stored(
        &mut self,
        view: &MaterializedView,
        time_range_ms: (i64, i64),
        location: WindowLocation,
        schema: SchemaRef,
    ) -> Result<(), Error> {
        self.check_after(view.node_id, time_range_ms)?;
        let slot = WindowSlot {
            key: WindowKey {
                view: view.node_id,
                end_ms: time_range_ms.1,
            },
            schema,
            bytes: 0,
            state: Mutex::new((SlotState::Stored(location), false)),
            tier: self.tier.clone(),
        };
        self.push(view, time_range_ms, slot);
        Ok(())
    }

    /// Registers `readers`, the refresh groups that read `view`, as having
    /// committed nothing yet: until each commits, `view` keeps every row.
    pub fn hold_for_readers(&mut self, view: PhysicalASAPNodeId, readers: &[usize]) {
        let held = self.readers.entry(view).or_default();
        for &reader in readers {
            held.entry(reader).or_insert(i64::MIN);
        }
    }

    /// Reader group `reader` committed its window ending `end_ms`, reading
    /// `view`: rows of `view` ending at or before it are no longer held.
    pub fn reader_committed(&mut self, view: PhysicalASAPNodeId, reader: usize, end_ms: i64) {
        let through = self
            .readers
            .entry(view)
            .or_default()
            .entry(reader)
            .or_insert(end_ms);
        *through = (*through).max(end_ms);
    }

    /// Every view's rows: per view, each window's `(start, end]` and
    /// batches, oldest first (cold windows are decoded; a window that
    /// cannot be read is left out).
    #[doc(hidden)]
    pub fn rows(&self) -> ViewRowsByView {
        self.by_view
            .iter()
            .map(|(view, rows)| {
                let windows = rows
                    .iter()
                    .filter_map(|w| {
                        let batches = w.slot.batches().ok()?;
                        Some((w.time_range_ms, batches.as_ref().clone()))
                    })
                    .collect();
                (*view, windows)
            })
            .collect()
    }

    /// Appends `batches` as `view`'s rows covering `time_range_ms`
    /// (`(start, end]`), then drops its rows ending `view.retention_ms()`
    /// or more before `end` (the newest are always kept), except those a
    /// reader group has yet to read ([`Self::hold_for_readers`]). Bad input when
    /// the range is empty or starts before the end of the rows appended
    /// last (the store is append-only). Each text column (a series
    /// identity or a label) is stored with the view's shared texts, so a
    /// text is held once per view however many windows it is in.
    pub fn append(
        &mut self,
        view: &MaterializedView,
        time_range_ms: (i64, i64),
        batches: Vec<Batch>,
    ) -> Result<(), Error> {
        self.check_after(view.node_id, time_range_ms)?;
        let schema = batches
            .first()
            .map(|batch| batch.schema().clone())
            .unwrap_or_else(|| {
                Arc::new(asap_executor::planner::ir::schema::Schema::new(Vec::new()))
            });
        let batches = batches
            .into_iter()
            .enumerate()
            .map(|(part, batch)| self.share_texts(view.node_id, part, batch))
            .collect::<Result<Vec<_>, Error>>()?;
        let bytes = batches.iter().map(window_batch_bytes).sum::<usize>() as u64;
        let batches = Arc::new(batches);
        let state = match &self.tier {
            Some(tier) => {
                tier.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
                SlotState::Pending(batches)
            }
            None => SlotState::Pinned(batches),
        };
        let slot = WindowSlot {
            key: WindowKey {
                view: view.node_id,
                end_ms: time_range_ms.1,
            },
            schema,
            bytes,
            state: Mutex::new((state, false)),
            tier: self.tier.clone(),
        };
        self.push(view, time_range_ms, slot);
        Ok(())
    }

    /// `batch`, part `part` of its window, with each text column keyed into
    /// that part's shared texts of `view`.
    fn share_texts(
        &mut self,
        view: PhysicalASAPNodeId,
        part: usize,
        batch: Batch,
    ) -> Result<Batch, Error> {
        let schema = batch.schema().clone();
        let mut changed = false;
        let mut columns = Vec::with_capacity(schema.fields.len());
        for (index, field) in schema.fields.iter().enumerate() {
            if let Some(states) = batch.state_column(index) {
                let indices = batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .ok_or_else(|| Error::Invalid("state indices are not u32".into()))?
                    .clone();
                columns.push(BatchColumn::States {
                    indices,
                    states: states.clone(),
                });
                continue;
            }
            let column = batch.column(index);
            let shared = if field.dtype == FieldDataType::Plain(DataType::Utf8) {
                let texts = self.texts.entry((view, part, index)).or_default().clone();
                let mut texts = texts.lock().unwrap_or_else(|e| e.into_inner());
                texts.share(column)?
            } else {
                None
            };
            match shared {
                Some(array) => {
                    changed |= !Arc::ptr_eq(&array, column);
                    columns.push(BatchColumn::Plain(array));
                }
                None => columns.push(BatchColumn::Plain(column.clone())),
            }
        }
        if !changed {
            return Ok(batch);
        }
        Batch::try_from_columns(schema, columns)
    }

    /// The end of `view`'s newest stored rows.
    pub fn stored_through(&self, view: PhysicalASAPNodeId) -> Option<i64> {
        self.by_view
            .get(&view)?
            .last()
            .map(|window| window.time_range_ms.1)
    }

    /// Bytes of the stored rows: each window in memory as counted when it
    /// was appended (states included, whether or not a run has read them
    /// since), each cached window as the cache charges it, each view's
    /// shared texts once, and each live text dictionary of the segments
    /// holding stored windows once (built when one of their windows is read
    /// back).
    pub fn bytes(&self) -> usize {
        let windows: usize = match &self.tier {
            None => self
                .by_view
                .values()
                .flatten()
                .map(|window| window.slot.bytes as usize)
                .sum(),
            Some(tier) => {
                let mut pending_and_pinned_bytes = 0;
                let mut dictionary_bytes = 0;
                let mut segments_counted = BTreeSet::new();
                for window in self.by_view.values().flatten() {
                    match &window.slot.lock().0 {
                        SlotState::Pending(_) | SlotState::Pinned(_) => {
                            pending_and_pinned_bytes += window.slot.bytes as usize
                        }
                        SlotState::Stored(location) => {
                            if segments_counted.insert(Arc::as_ptr(location.segment())) {
                                dictionary_bytes += location.segment().dictionary_bytes();
                            }
                        }
                    }
                }
                pending_and_pinned_bytes + dictionary_bytes + tier.cache.stats().bytes as usize
            }
        };
        let texts: usize = self
            .texts
            .values()
            .map(|texts| texts.lock().unwrap_or_else(|e| e.into_inner()).bytes())
            .sum();
        windows + texts
    }

    /// `view`'s rows whose ranges tile `request.time_range_ms` exactly;
    /// fails when one is missing.
    fn read(
        &self,
        view: &MaterializedView,
        request: &MaterializedViewRequest,
        context: RunContext,
    ) -> Result<OutputStream<'_, Batch>, Error> {
        let (requested_start, end) = request.time_range_ms;
        // With the stream start declared (and no restart since), a range
        // reaching back before the view's first window reads the rows that
        // exist (PromQL semantics while a window is still filling); a gap
        // after the first window is still missing data. Otherwise the
        // skipped first window had data, so it is missing too.
        let floor = self.stream_start_ms.map(|start| {
            self.first_start
                .get(&view.node_id)
                .copied()
                .unwrap_or(start)
        });
        let start = match floor {
            Some(first) if requested_start < first => first.min(end),
            _ => requested_start,
        };
        let missing = || {
            Error::Invalid(format!(
                "materialized view {} has no rows tiling ({requested_start}, {end}]",
                view.node_id
            ))
        };
        let rows: &[ViewWindow] = match self.by_view.get(&view.node_id) {
            Some(rows) => rows,
            // Wholly before the stream start: no data, not missing data.
            None if start == end => &[],
            None => return Err(missing()),
        };
        // Rows are disjoint and oldest first, so the rows inside the range
        // are one slice: from the first starting at or after `start` to
        // the last ending at or before `end`.
        let first = rows.partition_point(|window| window.time_range_ms.0 < start);
        let past_last = rows.partition_point(|window| window.time_range_ms.1 <= end);
        let selected: &[ViewWindow] = rows.get(first..past_last).unwrap_or_default();
        // The selected ranges, oldest first, must tile `(start, end]`.
        let mut covered_to = start;
        for window in selected {
            let (row_start, row_end) = window.time_range_ms;
            if row_start != covered_to {
                return Err(missing());
            }
            covered_to = row_end;
        }
        if covered_to != end {
            return Err(missing());
        }
        // Cold windows are decoded as the stream is pulled, so a run holds
        // one decoded window at a time beyond what the cache keeps.
        Ok(
            stream::iter(selected.iter().map(|window| window.slot.clone()))
                .flat_map(move |slot| {
                    let batches: Vec<Result<Batch, Error>> = if context.is_cancelled() {
                        vec![Err(Error::Cancelled)]
                    } else {
                        match slot.batches() {
                            Ok(batches) => batches.iter().cloned().map(Ok).collect(),
                            Err(error) => vec![Err(error)],
                        }
                    };
                    stream::iter(batches)
                })
                .boxed_local(),
        )
    }
}

/// A window batch's bytes apart from its shared texts: its own buffers and
/// states ([`Batch::memory_bytes`]) less each text column's values array,
/// which is shared and counted once by its owner: the view's
/// [`SharedTexts`] for a window as appended, its segment's dictionary for
/// a window read back from its file. A window's cache charge both when
/// appended and when read back (plus, read back, its mapped state columns:
/// [`WindowLocation::read`]).
fn window_batch_bytes(batch: &Batch) -> usize {
    let shared: usize = (0..batch.schema().fields.len())
        .filter(|&index| batch.state_column(index).is_none())
        .filter_map(|index| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .map(|dictionary| dictionary.values().get_array_memory_size())
        })
        .sum();
    batch.memory_bytes().saturating_sub(shared)
}

/// The newest published snapshot of the store, which every query run reads.
pub struct PublishedStore {
    snapshot: RwLock<(RawShards, Arc<ViewStore>)>,
    /// The watermark as of the raw data published, `i64::MIN` before the
    /// first: no sample at or before it is expected any more.
    watermark_ms: std::sync::atomic::AtomicI64,
}

impl PublishedStore {
    pub fn new(raw_data: RawShards) -> Self {
        Self {
            snapshot: RwLock::new((raw_data, Arc::default())),
            watermark_ms: std::sync::atomic::AtomicI64::new(i64::MIN),
        }
    }

    /// Makes `raw_data`, complete through `watermark_ms`, what new runs
    /// read.
    pub fn publish_raw_data(&self, raw_data: RawShards, watermark_ms: Option<i64>) {
        self.snapshot.write().unwrap_or_else(|e| e.into_inner()).0 = raw_data;
        if let Some(watermark_ms) = watermark_ms {
            self.watermark_ms.fetch_max(watermark_ms, Ordering::SeqCst);
        }
    }

    /// The watermark as of the raw data published; `None` before the
    /// first.
    pub fn watermark_ms(&self) -> Option<i64> {
        Some(self.watermark_ms.load(Ordering::SeqCst)).filter(|&w| w != i64::MIN)
    }

    /// Makes `views` what new runs read.
    pub fn publish_views(&self, views: Arc<ViewStore>) {
        self.snapshot.write().unwrap_or_else(|e| e.into_inner()).1 = views;
    }

    /// The newest published raw data and views.
    pub fn snapshot(&self) -> (RawShards, Arc<ViewStore>) {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// One query-time result's state.
enum ResultState<E> {
    /// Its first reader is computing it; others wait on the entry.
    Computing,
    /// Computed: the rows and their bytes.
    Done(Arc<Vec<Batch>>, usize),
    /// Its computation failed; the readers that waited get the error.
    Failed(E),
}

/// One query-time result and the condition its waiters wait on.
type QueryTimeEntry<E> = Arc<(Mutex<ResultState<E>>, Condvar)>;

/// The materialized view store's query-time partition: the output of each
/// query-time `OneEvaluation` node at one evaluation time `T`, shared by
/// every query run at `T` that reads it, keyed by `(T, node)`. Query
/// workers write it during their runs, so unlike the ingestion-time views
/// it is not a published snapshot. A missing result is computed by the
/// first run that needs it while the others wait for it (single flight);
/// a failure reaches the runs that waited and is not kept. Only a result
/// at a time the watermark has passed is kept (its inputs are complete);
/// one at a later time is computed by each run that needs it. A result is
/// kept while `T` is within `retention_ms` of the watermark, and the
/// oldest are dropped while more than `max_bytes` are held.
/// The binding key of a query-time result computed with no intent binding.
pub const UNBOUND: u64 = 0;

pub struct QueryTimeResults<E = crate::query::Unanswered> {
    /// By evaluation time, node and binding key ([`UNBOUND`]: no intent
    /// binding).
    entries: Mutex<BTreeMap<(i64, PhysicalASAPNodeId, u64), QueryTimeEntry<E>>>,
    retention_ms: i64,
    max_bytes: usize,
    bytes: AtomicU64,
    computes: AtomicU64,
    hits: AtomicU64,
}

impl<E: Clone> QueryTimeResults<E> {
    pub fn new(retention_ms: i64, max_bytes: usize) -> Self {
        Self {
            entries: Mutex::default(),
            retention_ms,
            max_bytes,
            bytes: AtomicU64::new(0),
            computes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        }
    }

    /// [`Self::get_or_compute`] for `node` computed under one binding of an
    /// intent's holes (`binding`, a hash of the bound values; never 0, the
    /// unbound result's key): kept apart from its result under any other
    /// binding at the same time.
    pub fn get_or_compute_bound(
        &self,
        node: PhysicalASAPNodeId,
        time_ms: i64,
        binding: u64,
        watermark_ms: Option<i64>,
        compute: impl FnOnce() -> Result<Vec<Batch>, E>,
    ) -> Result<Arc<Vec<Batch>>, E> {
        debug_assert_ne!(binding, UNBOUND, "0 keys the unbound result");
        self.get_or_compute_keyed(node, time_ms, binding, watermark_ms, compute)
    }

    /// `node`'s output at `time_ms`: stored, or computed now by `compute`
    /// (once, however many runs ask at once, when `time_ms` is at or
    /// before `watermark_ms`; by each run otherwise).
    pub fn get_or_compute(
        &self,
        node: PhysicalASAPNodeId,
        time_ms: i64,
        watermark_ms: Option<i64>,
        compute: impl FnOnce() -> Result<Vec<Batch>, E>,
    ) -> Result<Arc<Vec<Batch>>, E> {
        self.get_or_compute_keyed(node, time_ms, UNBOUND, watermark_ms, compute)
    }

    /// [`Self::get_or_compute`] under the binding key `binding`.
    fn get_or_compute_keyed(
        &self,
        node: PhysicalASAPNodeId,
        time_ms: i64,
        binding: u64,
        watermark_ms: Option<i64>,
        compute: impl FnOnce() -> Result<Vec<Batch>, E>,
    ) -> Result<Arc<Vec<Batch>>, E> {
        if watermark_ms.is_none_or(|watermark| time_ms > watermark) {
            self.computes.fetch_add(1, Ordering::Relaxed);
            return compute().map(Arc::new);
        }
        let (entry, computer) = {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            match entries.get(&(time_ms, node, binding)) {
                Some(entry) => (entry.clone(), false),
                None => {
                    let entry: QueryTimeEntry<E> =
                        Arc::new((Mutex::new(ResultState::Computing), Condvar::new()));
                    entries.insert((time_ms, node, binding), entry.clone());
                    (entry, true)
                }
            }
        };
        let (state, done) = &*entry;
        if !computer {
            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
            while matches!(*state, ResultState::Computing) {
                state = done.wait(state).unwrap_or_else(|e| e.into_inner());
            }
            self.hits.fetch_add(1, Ordering::Relaxed);
            return match &*state {
                ResultState::Done(batches, _) => Ok(batches.clone()),
                ResultState::Failed(error) => Err(error.clone()),
                ResultState::Computing => unreachable!("waited above"),
            };
        }
        self.computes.fetch_add(1, Ordering::Relaxed);
        let result = compute().map(Arc::new);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let held = entries
            .get(&(time_ms, node, binding))
            .is_some_and(|held| Arc::ptr_eq(held, &entry));
        {
            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
            *state = match &result {
                Ok(batches) => {
                    let bytes = batches.iter().map(Batch::memory_bytes).sum::<usize>();
                    if held {
                        self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
                    }
                    ResultState::Done(batches.clone(), bytes)
                }
                Err(error) => ResultState::Failed(error.clone()),
            };
            done.notify_all();
        }
        if result.is_err() && held {
            entries.remove(&(time_ms, node, binding));
        }
        if let Some(watermark_ms) = watermark_ms {
            self.drop_old(&mut entries, watermark_ms);
        }
        result
    }

    /// Drops the results more than the retention behind `watermark_ms`,
    /// then the oldest while more than `max_bytes` are held; never one
    /// being computed (its computer finds it gone and does not count it).
    fn drop_old(
        &self,
        entries: &mut BTreeMap<(i64, PhysicalASAPNodeId, u64), QueryTimeEntry<E>>,
        watermark_ms: i64,
    ) {
        let oldest_kept_ms = watermark_ms.saturating_sub(self.retention_ms);
        let keys: Vec<(i64, PhysicalASAPNodeId, u64)> = entries.keys().copied().collect();
        for key in keys {
            let expired = key.0 < oldest_kept_ms;
            let over = self.bytes.load(Ordering::Relaxed) as usize > self.max_bytes;
            if !expired && !over {
                break;
            }
            let bytes = {
                let Ok(state) = entries[&key].0.try_lock() else {
                    continue;
                };
                match &*state {
                    ResultState::Computing => continue,
                    ResultState::Done(_, bytes) => *bytes,
                    ResultState::Failed(_) => 0,
                }
            };
            entries.remove(&key);
            self.bytes.fetch_sub(bytes as u64, Ordering::Relaxed);
        }
    }

    /// Bytes of the results held.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Results held, computed or being computed.
    pub fn len(&self) -> usize {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Results computed so far (misses), kept or not.
    pub fn computes(&self) -> u64 {
        self.computes.load(Ordering::Relaxed)
    }

    /// Reads served by a result another run computed, waiting for it if
    /// needed.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }
}

/// Every metric a `Scan` of `nodes` reads.
pub fn scanned_metrics<'a>(
    nodes: impl IntoIterator<
        Item = &'a asap_executor::planner::plan::physical_asap_dag::PhysicalASAPDAGNode,
    >,
) -> BTreeSet<String> {
    use asap_executor::planner::ir::{NonASAPOp, Operator};
    nodes
        .into_iter()
        .filter_map(|node| match &node.payload {
            Operator::NonASAP(NonASAPOp::Scan { source, .. }) => {
                Some(stored_series(source).to_string())
            }
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_executor::planner::ir::scalar::expr_ir::{CompareOpKind, ScalarValue};
    use asap_executor::planner::ir::scalar::{ExprSemantics, ScalarExpr};
    use asap_executor::planner::ir::schema::{Field, Schema};
    use asap_executor::values::Value;

    use crate::series_ids::intern_pairs;

    /// The rows the row-wise store this one replaced read: every retained
    /// sample of the metric in `(start, end]`, in arrival order, with the
    /// series identity serialized per series.
    fn row_read(
        samples: &[RawSample],
        schema: &Schema,
        range: Option<(i64, i64)>,
    ) -> Vec<Vec<Value>> {
        samples
            .iter()
            .filter(|s| {
                range.is_none_or(|(start, end)| start < s.timestamp_ms && s.timestamp_ms <= end)
            })
            .map(|sample| {
                schema
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        if Some(index) == schema.time_index {
                            Value::Timestamp(sample.timestamp_ms)
                        } else if field.name == PROMQL_SERIES_IDENTITY {
                            let labels: &BTreeMap<String, String> = sample.labels;
                            Value::Utf8(serde_json::to_string(labels).unwrap().into())
                        } else if field.name == "value" {
                            Value::Float64(sample.value)
                        } else {
                            Value::Utf8(
                                sample
                                    .labels
                                    .get(&field.name)
                                    .cloned()
                                    .unwrap_or_default()
                                    .into(),
                            )
                        }
                    })
                    .collect()
            })
            .collect()
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
                Field::plain("job", DataType::Utf8, false),
            ],
            0,
            vec![],
        ))
    }

    /// Samples of `m_store_test` from four series (two sharing a `job`, one
    /// without one) every 700 ms over 30 s, sent in requests of 3 s with
    /// series interleaved, plus one late sample.
    fn samples() -> Vec<Vec<RawSample>> {
        let series = [
            intern_pairs(&[("__name__", "m_store_test"), ("job", "a"), ("i", "1")]),
            intern_pairs(&[("__name__", "m_store_test"), ("job", "a"), ("i", "2")]),
            intern_pairs(&[("__name__", "m_store_test"), ("job", "b"), ("i", "3")]),
            intern_pairs(&[("__name__", "m_store_test"), ("i", "4")]),
        ];
        let mut requests: Vec<Vec<RawSample>> = Vec::new();
        for t in (0..30_000).step_by(700) {
            if t % 3_000 < 700 {
                requests.push(Vec::new());
            }
            for (index, series) in series.iter().enumerate() {
                requests.last_mut().unwrap().push(RawSample {
                    labels: series,
                    timestamp_ms: t + index as i64,
                    value: (t / 100 + index as i64) as f64,
                    fields: Box::default(),
                });
            }
        }
        requests.push(vec![RawSample {
            labels: series[0],
            timestamp_ms: 4_242,
            value: -1.0,
            fields: Box::default(),
        }]);
        requests
    }

    fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<String> {
        let mut text: Vec<String> = rows.drain(..).map(|row| format!("{row:?}")).collect();
        text.sort();
        text
    }

    fn read_rows(
        raw: &RawData,
        schema: &Arc<Schema>,
        range: Option<(i64, i64)>,
        reads: Option<&RawReads>,
    ) -> Vec<Vec<Value>> {
        let request = RawDataRequest {
            time_range_ms: range,
            schema,
            predicates: &[],
        };
        raw.read("m_store_test", &request, reads, None)
            .unwrap()
            .batches
            .iter()
            .flat_map(Batch::to_rows)
            .collect()
    }

    /// A columnar read returns the rows the row-wise read returned, for
    /// ranges inside one pane, across panes (the open one included) and
    /// unbounded, before and after panes are compacted; and so do reads
    /// that share converted chunks, as a range request's steps do.
    #[test]
    fn columnar_read_returns_the_row_read_rows() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        let ranges = [
            None,
            Some((5_000, 10_000)),
            Some((4_000, 4_242)),
            Some((2_100, 27_001)),
            Some((25_000, 40_000)),
            Some((-10, 0)),
        ];
        for sealed in [false, true] {
            if sealed {
                raw.seal_through(20_000);
            }
            let shared = RawReads::default();
            for range in ranges {
                for reads in [None, Some(&shared), Some(&shared)] {
                    assert_eq!(
                        sorted(read_rows(&raw, &schema, range, reads)),
                        sorted(row_read(&all, &schema, range)),
                        "range {range:?}, sealed {sealed}, shared {}",
                        reads.is_some()
                    );
                }
            }
            let converted: usize = shared.shards.iter().map(|s| s.lock().unwrap().len()).sum();
            assert_eq!(converted, raw.chunks().count(), "each chunk converted once");
        }
        // A closed pane is compacted into one chunk; the open ones are not.
        let panes = &raw.by_metric["m_store_test"].panes;
        assert_eq!(panes[&5_000].len(), 1);
        assert!(panes[&25_000].len() > 1);
    }

    /// `job = 'v'` on the test schema's `job` column.
    fn job_is(value: &str) -> ScalarExpr<()> {
        ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(3)),
            op: CompareOpKind::Eq,
            right: Box::new(ScalarExpr::Literal(ScalarValue::Utf8(value.into()))),
            semantics: ExprSemantics::Sql,
        }
    }

    /// A read of `m_store_test` with `predicates`: its rows, batches and
    /// rows in the time range.
    fn read_with(
        raw: &RawData,
        schema: &Arc<Schema>,
        range: Option<(i64, i64)>,
        predicates: &[ScalarExpr<()>],
        reads: Option<&RawReads>,
        partition: Option<&PartitionReads>,
    ) -> (Vec<Vec<Value>>, usize, u64) {
        let request = RawDataRequest {
            time_range_ms: range,
            schema,
            predicates,
        };
        let read = raw
            .read("m_store_test", &request, reads, partition)
            .unwrap();
        let rows = read.batches.iter().flat_map(Batch::to_rows).collect();
        (rows, read.batches.len(), read.rows_in_time_range)
    }

    /// The samples of the series whose `job` is `job`.
    fn of_job(samples: &[RawSample], job: &str) -> Vec<RawSample> {
        samples
            .iter()
            .filter(|s| s.labels.get("job").map(String::as_str) == Some(job))
            .cloned()
            .collect()
    }

    /// A read whose predicates restrict `job` returns the rows of the
    /// series holding it only, the rows the executor's filter would keep,
    /// for ranges inside one pane, across panes and unbounded, before and
    /// after compaction, with and without shared conversions; its rows in
    /// the time range are the rows a read without predicates returns.
    #[test]
    fn label_selected_read_returns_the_selected_series_rows() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let job_a = of_job(&all, "a");
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        let ranges = [
            None,
            Some((5_000, 10_000)),
            Some((4_000, 4_242)),
            Some((2_100, 27_001)),
        ];
        for sealed in [false, true] {
            if sealed {
                raw.seal_through(20_000);
            }
            let shared = RawReads::default();
            for range in ranges {
                for reads in [None, Some(&shared), Some(&shared)] {
                    let what = format!(
                        "range {range:?}, sealed {sealed}, shared {}",
                        reads.is_some()
                    );
                    let (rows, _, in_range) =
                        read_with(&raw, &schema, range, &[job_is("a")], reads, None);
                    assert_eq!(
                        sorted(rows),
                        sorted(row_read(&job_a, &schema, range)),
                        "{what}"
                    );
                    assert_eq!(
                        in_range as usize,
                        row_read(&all, &schema, range).len(),
                        "{what}: rows in the time range"
                    );
                }
            }
        }
    }

    /// A predicate the store does not recognize (`job != 'a'`) reads every
    /// series, as before: the executor applies it. (Passes before the
    /// implementation: a guard.)
    #[test]
    fn unrecognized_predicates_read_every_series() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        let not_a = ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(3)),
            op: CompareOpKind::Ne,
            right: Box::new(ScalarExpr::Literal(ScalarValue::Utf8("a".into()))),
            semantics: ExprSemantics::Sql,
        };
        let (rows, _, _) = read_with(&raw, &schema, None, &[not_a], None, None);
        assert_eq!(sorted(rows), sorted(row_read(&all, &schema, None)));
    }

    /// A chunk holding none of the selected series yields no batch.
    #[test]
    fn chunks_without_a_selected_series_are_skipped() {
        let schema = schema();
        let a = intern_pairs(&[("__name__", "m_store_test"), ("job", "a"), ("i", "1")]);
        let b = intern_pairs(&[("__name__", "m_store_test"), ("job", "b"), ("i", "3")]);
        let sample = |labels, timestamp_ms| RawSample {
            labels,
            timestamp_ms,
            value: 1.0,
            fields: Box::default(),
        };
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        // Pane 5 000: both series; pane 10 000: `b` only, in two chunks.
        raw.append(&[sample(a, 1_000), sample(b, 1_000)]);
        raw.append(&[sample(b, 6_000)]);
        raw.append(&[sample(b, 7_000)]);
        let range = Some((0, 10_000));
        let (rows, batches, in_range) = read_with(&raw, &schema, range, &[job_is("a")], None, None);
        assert_eq!((rows.len(), batches, in_range), (1, 1, 4));
        let (rows, batches, in_range) =
            read_with(&raw, &schema, range, &[job_is("none")], None, None);
        assert_eq!((rows.len(), batches, in_range), (0, 0, 4));
    }

    /// Reads sharing converted chunks keep a selected conversion apart from
    /// the whole one and from another selection's, in either order; reads
    /// of one selection convert each chunk once.
    #[test]
    fn shared_conversions_keep_selections_apart() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        let shared = RawReads::default();
        let whole = sorted(row_read(&all, &schema, None));
        let job_a = sorted(row_read(&of_job(&all, "a"), &schema, None));
        let job_b = sorted(row_read(&of_job(&all, "b"), &schema, None));
        for _ in 0..2 {
            for (predicates, expected) in [
                (vec![], &whole),
                (vec![job_is("a")], &job_a),
                (vec![job_is("b")], &job_b),
                (vec![], &whole),
            ] {
                let (rows, _, _) = read_with(&raw, &schema, None, &predicates, Some(&shared), None);
                assert_eq!(&sorted(rows), expected, "{predicates:?}");
            }
        }
        // Each chunk once whole, and once per selection keeping some but
        // not all of its series (one keeping all reads the whole
        // conversion; one keeping none converts nothing).
        let cut_by = |job: &str| {
            raw.chunks()
                .filter(|c| {
                    let kept = c
                        .series
                        .iter()
                        .filter(|s| s.get("job").map(String::as_str) == Some(job))
                        .count();
                    0 < kept && kept < c.series.len()
                })
                .count()
        };
        let converted = shared.conversions.load(Ordering::Relaxed) as usize;
        assert_eq!(converted, raw.chunks().count() + cut_by("a") + cut_by("b"));
    }

    /// An ingestion run's part of the series and the label selection
    /// compose: the rows of the part's series that the predicates select.
    #[test]
    fn series_partition_and_label_selection_compose() {
        let schema = schema();
        let requests = samples();
        let all: Vec<RawSample> = requests.iter().flatten().cloned().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        for request in &requests {
            raw.append(request);
        }
        for index in 0..2 {
            let partition = SeriesPartition { index, count: 2 };
            let reads = PartitionReads::new(partition);
            let expected: Vec<RawSample> = of_job(&all, "a")
                .into_iter()
                .filter(|s| partition.holds(s.labels.id))
                .collect();
            let (rows, _, _) = read_with(&raw, &schema, None, &[job_is("a")], None, Some(&reads));
            assert_eq!(
                sorted(rows),
                sorted(row_read(&expected, &schema, None)),
                "partition {index}"
            );
        }
    }

    // --- Tables stored by series key (`crate::table_layout`) ---

    const TABLE: &str = "t_store_rows";

    /// `(ts, job, instance, value)`: a table read.
    fn table_schema() -> Arc<Schema> {
        Arc::new(Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("job", DataType::Utf8, false),
                Field::plain("instance", DataType::Utf8, false),
                Field::plain("value", DataType::Float64, false),
            ],
            0,
            vec![],
        ))
    }

    /// One table row: job, instance, time, value.
    type TableRow = (&'static str, String, i64, f64);

    /// Rows of [`TABLE`] every 300 ms over 30 s, in requests of 2 s: job
    /// `a` with instances i0..i2 and job `b` with i3, i4, plus i5 (job b)
    /// from 20 s on only; rows of one request interleave jobs, and times
    /// repeat across jobs.
    fn table_rows() -> Vec<Vec<TableRow>> {
        let mut requests: Vec<Vec<TableRow>> = Vec::new();
        for t in (0..30_000).step_by(300) {
            if t % 2_000 < 300 {
                requests.push(Vec::new());
            }
            for i in 0..6 {
                if i == 5 && t < 20_000 {
                    continue;
                }
                let job = if i < 3 { "a" } else { "b" };
                requests.last_mut().unwrap().push((
                    job,
                    format!("i{i}"),
                    t + (5 - i) * 7,
                    (t / 300 * 10 + i) as f64,
                ));
            }
        }
        requests
    }

    /// `rows` as samples of the label layout: each `(job, instance)` its
    /// own series.
    fn label_layout(rows: &[TableRow]) -> Vec<RawSample> {
        rows.iter()
            .map(|(job, instance, t, v)| RawSample {
                labels: intern_pairs(&[
                    ("__name__", TABLE),
                    ("instance", instance.as_str()),
                    ("job", *job),
                ]),
                timestamp_ms: *t,
                value: *v,
                fields: Box::default(),
            })
            .collect()
    }

    /// `rows` as samples of the table keyed by `job`: one series per job,
    /// `instance` a field.
    fn keyed_layout(rows: &[TableRow]) -> Vec<RawSample> {
        rows.iter()
            .map(|(job, instance, t, v)| RawSample {
                labels: intern_pairs(&[("__name__", TABLE), ("job", *job)]),
                timestamp_ms: *t,
                value: *v,
                fields: Box::new([("instance", instance.clone().into_boxed_str())]),
            })
            .collect()
    }

    /// The table's rows in `range`, as a read of [`table_schema`] returns
    /// them.
    fn table_read(rows: &[TableRow], range: Option<(i64, i64)>) -> Vec<Vec<Value>> {
        rows.iter()
            .filter(|(_, _, t, _)| range.is_none_or(|(start, end)| start < *t && *t <= end))
            .map(|(job, instance, t, v)| {
                vec![
                    Value::Timestamp(*t),
                    Value::Utf8((*job).into()),
                    Value::Utf8(instance.as_str().into()),
                    Value::Float64(*v),
                ]
            })
            .collect()
    }

    fn table_data(requests: &[Vec<RawSample>]) -> RawData {
        let mut raw = RawData::for_metrics(&[TABLE.to_string()], 5_000);
        for request in requests {
            raw.append(request);
        }
        raw
    }

    /// A read of [`TABLE`] with `predicates`: its batches and rows in the
    /// time range.
    fn table_read_with(
        raw: &RawData,
        range: Option<(i64, i64)>,
        predicates: &[ScalarExpr<()>],
        reads: Option<&RawReads>,
    ) -> (Vec<Batch>, u64) {
        let schema = table_schema();
        let request = RawDataRequest {
            time_range_ms: range,
            schema: &schema,
            predicates,
        };
        let read = raw.read(TABLE, &request, reads, None).unwrap();
        (read.batches, read.rows_in_time_range)
    }

    fn rows_of(batches: &[Batch]) -> Vec<Vec<Value>> {
        batches.iter().flat_map(Batch::to_rows).collect()
    }

    /// `column = 'v'` (`in_list`: `column IN (..)`) on [`table_schema`].
    fn text_is(column: usize, values: &[&str]) -> ScalarExpr<()> {
        let literal = |v: &str| ScalarExpr::Literal(ScalarValue::Utf8(v.into()));
        match values {
            [one] => ScalarExpr::Compare {
                left: Box::new(ScalarExpr::Column(column)),
                op: CompareOpKind::Eq,
                right: Box::new(literal(one)),
                semantics: ExprSemantics::Sql,
            },
            many => ScalarExpr::InList {
                expr: Box::new(ScalarExpr::Column(column)),
                list: many.iter().map(|v| literal(v)).collect(),
                negated: false,
            },
        }
    }

    /// A table keyed by `job` reads the same rows as the label layout
    /// (each `(job, instance)` its own series), for ranges in one pane,
    /// across panes and unbounded, before and after compaction, with and
    /// without shared conversions: a field column reads each row's own
    /// value.
    #[test]
    fn keyed_table_reads_the_label_layout_rows() {
        let requests = table_rows();
        let rows: Vec<TableRow> = requests.iter().flatten().cloned().collect();
        let mut labels = table_data(&requests.iter().map(|r| label_layout(r)).collect::<Vec<_>>());
        let mut keyed = table_data(&requests.iter().map(|r| keyed_layout(r)).collect::<Vec<_>>());
        let ranges = [
            None,
            Some((5_000, 10_000)),
            Some((4_000, 4_242)),
            Some((2_100, 27_001)),
        ];
        for sealed in [false, true] {
            if sealed {
                labels.seal_through(20_000);
                keyed.seal_through(20_000);
            }
            let shared = RawReads::default();
            for range in ranges {
                for reads in [None, Some(&shared), Some(&shared)] {
                    let what = format!(
                        "range {range:?}, sealed {sealed}, shared {}",
                        reads.is_some()
                    );
                    let expected = sorted(table_read(&rows, range));
                    let (batches, _) = table_read_with(&labels, range, &[], reads);
                    assert_eq!(sorted(rows_of(&batches)), expected, "label layout, {what}");
                    let (batches, _) = table_read_with(&keyed, range, &[], reads);
                    assert_eq!(sorted(rows_of(&batches)), expected, "keyed, {what}");
                }
            }
        }
    }

    /// A sealed pane of a keyed table holds each series' rows together, in
    /// time order (ties in arrival order): the pane's batch lists each job
    /// in one run, its times ascending.
    #[test]
    fn sealed_keyed_panes_hold_each_series_rows_together_in_time_order() {
        let requests = table_rows();
        let mut keyed = table_data(&requests.iter().map(|r| keyed_layout(r)).collect::<Vec<_>>());
        keyed.seal_through(30_000);
        for pane_end in [5_000, 10_000, 30_000] {
            let (batches, _) =
                table_read_with(&keyed, Some((pane_end - 5_000, pane_end)), &[], None);
            assert_eq!(batches.len(), 1, "pane {pane_end}: one chunk");
            // (job, time) of each row, in batch order.
            let rows: Vec<(String, i64)> = rows_of(&batches)
                .into_iter()
                .map(|row| match (&row[1], &row[0]) {
                    (Value::Utf8(job), Value::Timestamp(t)) => (job.to_string(), *t),
                    other => panic!("{other:?}"),
                })
                .collect();
            for pair in rows.windows(2) {
                if pair[0].0 == pair[1].0 {
                    assert!(
                        pair[0].1 <= pair[1].1,
                        "pane {pane_end}: time order in {pair:?}"
                    );
                }
            }
            let mut runs: Vec<&str> = Vec::new();
            for (job, _) in &rows {
                if runs.last() != Some(&job.as_str()) {
                    runs.push(job);
                }
            }
            assert_eq!(runs.len(), 2, "pane {pane_end}: one run per job: {runs:?}");
        }
    }

    /// In a keyed chunk's batch, a key column's dictionary has one entry per
    /// series of the chunk (its keys are the rows' series codes), and a
    /// field column's dictionary one entry per distinct value.
    #[test]
    fn key_columns_have_an_entry_per_series_and_fields_per_value() {
        let requests = table_rows();
        let mut keyed = table_data(&requests.iter().map(|r| keyed_layout(r)).collect::<Vec<_>>());
        keyed.seal_through(30_000);
        let dictionary_len = |batch: &Batch, column: usize| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .expect("text columns are dictionaries")
                .values()
                .len()
        };
        for (pane_end, instances) in [(5_000, 5), (30_000, 6)] {
            let (batches, _) =
                table_read_with(&keyed, Some((pane_end - 5_000, pane_end)), &[], None);
            assert_eq!(dictionary_len(&batches[0], 1), 2, "pane {pane_end}: job");
            assert_eq!(
                dictionary_len(&batches[0], 2),
                instances,
                "pane {pane_end}: instance"
            );
        }
    }

    /// A sealed chunk's columns are built once and shared by every later
    /// read, whatever run makes it (no shared conversions between them):
    /// the second read's columns are the first's arrays.
    #[test]
    fn sealed_chunk_columns_are_built_once_across_runs() {
        let requests = table_rows();
        for keyed_rows in [false, true] {
            let samples: Vec<Vec<RawSample>> = requests
                .iter()
                .map(|r| {
                    if keyed_rows {
                        keyed_layout(r)
                    } else {
                        label_layout(r)
                    }
                })
                .collect();
            let mut raw = table_data(&samples);
            raw.seal_through(30_000);
            let range = Some((5_000, 10_000));
            let (first, _) = table_read_with(&raw, range, &[], None);
            let (second, _) = table_read_with(&raw, range, &[], Some(&RawReads::default()));
            for column in 0..4 {
                let buffer = |batches: &[Batch]| {
                    batches[0].column(column).to_data().buffers()[0].as_ptr() as usize
                };
                assert_eq!(
                    buffer(&first),
                    buffer(&second),
                    "keyed {keyed_rows}, column {column}: built again"
                );
            }
        }
    }

    /// The columns a read builds count in the raw data's bytes; a pane
    /// compacted after a read reads its new rows (no column of a replaced
    /// chunk is served), and eviction frees the cached columns with their
    /// chunks.
    #[test]
    fn cached_columns_are_counted_and_follow_compaction_and_eviction() {
        let requests = table_rows();
        let rows: Vec<TableRow> = requests.iter().flatten().cloned().collect();
        let (early, late) = requests.split_at(requests.len() / 2);
        let mut keyed = table_data(&early.iter().map(|r| keyed_layout(r)).collect::<Vec<_>>());
        keyed.seal_through(10_000);
        let before = keyed.bytes();
        table_read_with(&keyed, None, &[], None);
        assert!(
            keyed.bytes() > before,
            "built columns are counted: {before} -> {}",
            keyed.bytes()
        );
        for request in late {
            keyed.append(&keyed_layout(request));
        }
        table_read_with(&keyed, None, &[], None);
        keyed.seal_through(30_000);
        let (batches, _) = table_read_with(&keyed, None, &[], None);
        assert_eq!(sorted(rows_of(&batches)), sorted(table_read(&rows, None)));
        keyed.evict_through(TABLE, 30_000);
        assert_eq!(keyed.bytes(), 0);
    }

    /// Pushdown on a key column selects series: `job = 'a'` returns job
    /// a's rows only (with their own instances), the rows in the time range
    /// counting every job's; a pane without job a's series yields no batch.
    #[test]
    fn pushdown_on_a_key_column_selects_series() {
        let requests = table_rows();
        let rows: Vec<TableRow> = requests.iter().flatten().cloned().collect();
        let job_a: Vec<TableRow> = rows.iter().filter(|r| r.0 == "a").cloned().collect();
        let mut keyed = table_data(&requests.iter().map(|r| keyed_layout(r)).collect::<Vec<_>>());
        for sealed in [false, true] {
            if sealed {
                keyed.seal_through(20_000);
            }
            for range in [None, Some((2_100, 27_001))] {
                let (batches, in_range) =
                    table_read_with(&keyed, range, &[text_is(1, &["a"])], None);
                assert_eq!(
                    sorted(rows_of(&batches)),
                    sorted(table_read(&job_a, range)),
                    "sealed {sealed}, {range:?}"
                );
                assert_eq!(in_range as usize, table_read(&rows, range).len());
            }
        }
        let mut only_b = table_data(&[keyed_layout(&[("b", "i3".into(), 1_000, 1.0)])]);
        only_b.seal_through(5_000);
        let (batches, in_range) = table_read_with(&only_b, None, &[text_is(1, &["a"])], None);
        assert_eq!((batches.len(), in_range), (0, 1));
    }

    /// Pushdown on a field column: a chunk whose dictionary holds none of
    /// the values yields no batch, and a chunk holding one returns only the
    /// rows with those values (the executor's filter would keep no other);
    /// it composes with a key column's selection.
    #[test]
    fn pushdown_on_a_field_column_skips_chunks_and_rows_without_the_values() {
        let requests = table_rows();
        let rows: Vec<TableRow> = requests.iter().flatten().cloned().collect();
        let mut keyed = table_data(&requests.iter().map(|r| keyed_layout(r)).collect::<Vec<_>>());
        keyed.seal_through(30_000);
        // i5 appears from 20 s on only: panes 25 000 and 30 000.
        let i5: Vec<TableRow> = rows.iter().filter(|r| r.1 == "i5").cloned().collect();
        let (batches, in_range) = table_read_with(&keyed, None, &[text_is(2, &["i5"])], None);
        assert_eq!(sorted(rows_of(&batches)), sorted(table_read(&i5, None)));
        assert_eq!(batches.len(), 2, "only the chunks holding i5");
        assert_eq!(in_range as usize, rows.len());
        // Field and key restrictions together.
        let selected: Vec<TableRow> = rows
            .iter()
            .filter(|r| r.0 == "a" && (r.1 == "i1" || r.1 == "i4"))
            .cloned()
            .collect();
        let predicates = [text_is(1, &["a"]), text_is(2, &["i1", "i4"])];
        let (batches, _) = table_read_with(&keyed, None, &predicates, Some(&RawReads::default()));
        assert_eq!(
            sorted(rows_of(&batches)),
            sorted(table_read(&selected, None))
        );
        // A value no chunk holds: nothing read.
        let (batches, _) = table_read_with(&keyed, None, &[text_is(2, &["i9"])], None);
        assert!(batches.is_empty());
    }

    /// A field restriction on a keyed table is judged per series once per
    /// read, not once per series per chunk: 2,000 series (one per job) over
    /// 6 panes, `instance IN (..)` on the field, with a key restriction too
    /// and with a pane where the field never takes the values; the rows
    /// equal a plain filter's, and with the restriction on the key only the
    /// selected series' rows are read.
    #[test]
    fn field_restrictions_on_many_series_match_a_plain_filter() {
        let jobs: Vec<&'static str> = (0..2_000)
            .map(|j| &*Box::leak(format!("j{j}").into_boxed_str()))
            .collect();
        let mut rows: Vec<TableRow> = Vec::new();
        for t in (0..30_000).step_by(1_000) {
            for (j, job) in jobs.iter().enumerate() {
                // i0..i3 rotate over the jobs; i3 never before 20 s.
                let i = (j + t as usize / 1_000) % 4;
                if i == 3 && t < 20_000 {
                    continue;
                }
                rows.push((job, format!("i{i}"), t + 1, (j + t as usize) as f64));
            }
        }
        let mut keyed = table_data(&[keyed_layout(&rows)]);
        keyed.seal_through(30_000);
        let cases: Vec<(Vec<ScalarExpr<()>>, Box<dyn Fn(&TableRow) -> bool>)> = vec![
            (
                vec![text_is(2, &["i1", "i3"])],
                Box::new(|r| r.1 == "i1" || r.1 == "i3"),
            ),
            (
                vec![text_is(1, &["j7", "j1999"]), text_is(2, &["i0", "i2"])],
                Box::new(|r| (r.0 == "j7" || r.0 == "j1999") && (r.1 == "i0" || r.1 == "i2")),
            ),
            (vec![text_is(1, &["j42"])], Box::new(|r| r.0 == "j42")),
        ];
        for (predicates, keep) in cases {
            for reads in [None, Some(RawReads::default())] {
                let (batches, _) = table_read_with(&keyed, None, &predicates, reads.as_ref());
                let expected: Vec<TableRow> = rows.iter().filter(|r| keep(r)).cloned().collect();
                assert_eq!(
                    sorted(rows_of(&batches)),
                    sorted(table_read(&expected, None))
                );
            }
        }
    }

    /// D1 (spec `parallel-query-exec`, I6): a read whose chunks are
    /// converted on the worker pool returns the sequential read's batches,
    /// cell for cell and in order, and its rows in the time range: a metric
    /// and a keyed table, with key and field predicates, with and without
    /// the read cache, and with a series partition; at parallelism 4 the
    /// chunks ran as pool tasks.
    #[test]
    fn a_chunk_parallel_read_equals_the_sequential_read() {
        let schema = schema();
        let all: Vec<RawSample> = samples().into_iter().flatten().collect();
        let mut metric = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        metric.append(&all);
        metric.seal_through(20_000);
        let requests = table_rows();
        let mut keyed = table_data(&requests.iter().map(|r| keyed_layout(r)).collect::<Vec<_>>());
        keyed.seal_through(20_000);
        let table = table_schema();
        let field_and_key = [text_is(1, &["a"]), text_is(2, &["i1", "i4"])];
        let field = [text_is(2, &["i5", "i2"])];
        let cases: Vec<(
            &RawData,
            &str,
            &Arc<Schema>,
            &[ScalarExpr<()>],
            Option<(i64, i64)>,
        )> = vec![
            (&metric, "m_store_test", &schema, &[], None),
            (
                &metric,
                "m_store_test",
                &schema,
                &[],
                Some((12_000, 27_000)),
            ),
            (&keyed, TABLE, &table, &[], None),
            (&keyed, TABLE, &table, &field_and_key, None),
            (&keyed, TABLE, &table, &field, Some((2_100, 27_001))),
        ];
        let partition = PartitionReads::new(SeriesPartition { index: 1, count: 3 });
        for (raw, name, schema, predicates, range) in cases {
            let request = RawDataRequest {
                time_range_ms: range,
                schema,
                predicates,
            };
            for (shared, part) in [(false, None), (true, None), (false, Some(&partition))] {
                let cache = RawReads::default();
                let reads = shared.then_some(&cache);
                let sequential = raw.read_with(name, &request, reads, part, 1).unwrap();
                assert_eq!(sequential.chunk_tasks, 0);
                let cache = RawReads::default();
                let reads = shared.then_some(&cache);
                let parallel = raw.read_with(name, &request, reads, part, 4).unwrap();
                let label = format!(
                    "{name} {range:?} {} predicates, shared {shared}, partition {}",
                    predicates.len(),
                    part.is_some()
                );
                assert_eq!(
                    parallel.rows_in_time_range, sequential.rows_in_time_range,
                    "{label}"
                );
                assert_eq!(parallel.batches.len(), sequential.batches.len(), "{label}");
                for (a, b) in parallel.batches.iter().zip(&sequential.batches) {
                    assert_eq!(
                        format!("{:?}", a.to_rows()),
                        format!("{:?}", b.to_rows()),
                        "{label}"
                    );
                }
                if sequential.batches.len() > 1 {
                    assert!(
                        parallel.chunk_tasks > 0,
                        "{label}: chunks not read on the pool"
                    );
                }
            }
        }
    }

    /// A read with random label predicates returns exactly the rows that
    /// the recognized ones keep, judged here row by row on the rows'
    /// texts, whatever holds the labels: a series per label set, a series
    /// key with the other label as a field, or either from pane to pane.
    /// Read with and without a time range and a series partition, on one
    /// thread and on the pool, with and without the read cache, before and
    /// after compaction. Rows may lack a label or hold an empty one; in
    /// half of the cases both labels take the same texts. The predicates
    /// are equalities, `IN`, `OR`s of equalities, `NOT`, `<>`, regular
    /// expressions, lists with `''` and values no row has. The same
    /// predicates then read rows that arrive late: of series, and of label
    /// values, first seen after the first read.
    #[test]
    fn a_filtered_read_returns_exactly_the_matching_rows() {
        const METRIC: &str = "t_filtered_reads";
        let compare = |column: usize, op: CompareOpKind, value: &str| ScalarExpr::Compare {
            left: Box::new(ScalarExpr::Column(column)),
            op,
            right: Box::new(ScalarExpr::Literal(ScalarValue::Utf8(value.into()))),
            semantics: ExprSemantics::Sql,
        };
        let mut state = 0x5eed_u64;
        let mut random = move |below: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % below
        };
        /// Job, instance, time, value.
        type Row = (String, String, i64, f64);
        let sample = |(job, instance, t, v): &Row, layout: usize| {
            let pane = window_end(*t, 5_000);
            let keyed = layout == 1 || layout == 2 && pane % 10_000 == 0;
            // An empty text is a label the row holds, or lacks.
            let held = |text: &str| !text.is_empty() || *t % 2 == 0;
            let mut pairs = vec![("__name__", METRIC)];
            if !keyed && held(instance) {
                pairs.push(("instance", instance));
            }
            if held(job) {
                pairs.push(("job", job));
            }
            RawSample {
                labels: intern_pairs(&pairs),
                timestamp_ms: *t,
                value: *v,
                fields: match keyed && held(instance) {
                    true => Box::new([("instance", instance.as_str().into())]),
                    false => Box::default(),
                },
            }
        };
        let schema = table_schema();
        let partition = PartitionReads::new(SeriesPartition { index: 1, count: 3 });
        let (mut kept_some, mut kept_none) = (0, 0);
        for case in 0..120 {
            let layout = case % 3;
            let kinds = [["j", "i"], ["w", "w"]][random(2)];
            // Texts of this case alone: the others' are not its rows'.
            let text = |kind: &str, i: usize| match i {
                0 => String::new(),
                i => format!("{kind}{case}_{i}"),
            };
            let mut row = |t: i64, new: usize| -> Row {
                let (job, instance) = (new + random(5), new + random(5));
                (text(kinds[0], job), text(kinds[1], instance), t, t as f64)
            };
            let early: Vec<Row> = (1..120).map(|t| row(t * 201, 0)).collect();
            let late: Vec<Row> = (1..60)
                .map(|t| row(t * 403 + 1, if t % 3 == 0 { 5 } else { 0 }))
                .collect();
            // Conjuncts, and the values the recognized ones allow.
            let mut allowed: [Option<Vec<String>>; 2] = [None, None];
            let mut predicates = Vec::new();
            for _ in 0..1 + random(4) {
                let which = random(2);
                let column = which + 1;
                // Early rows take the texts below 5, late rows those below 10.
                let texts = [4, 12][random(2)];
                let values: Vec<String> = (0..1 + random(4))
                    .map(|_| text(kinds[which], 1 + random(texts)))
                    .collect();
                let refs: Vec<&str> = values.iter().map(String::as_str).collect();
                let (predicate, recognized) = match random(8) {
                    0 => (text_is(column, &refs[..1]), Some(values[..1].to_vec())),
                    1 | 2 => (text_is(column, &refs), Some(values.clone())),
                    3 => (
                        ScalarExpr::BoolOr(refs.iter().map(|v| text_is(column, &[v])).collect()),
                        Some(values.clone()),
                    ),
                    4 => (ScalarExpr::Not(Box::new(text_is(column, &refs))), None),
                    5 => (compare(column, CompareOpKind::Ne, refs[0]), None),
                    6 => (compare(column, CompareOpKind::Regex, refs[0]), None),
                    // A missing label reads as ''.
                    _ => (text_is(column, &[refs[0], ""]), None),
                };
                predicates.push(predicate);
                if let Some(values) = recognized {
                    match &mut allowed[which] {
                        Some(kept) => kept.retain(|v| values.contains(v)),
                        none => *none = Some(values),
                    }
                }
            }
            let keeps = |(job, instance, ..): &Row| {
                [job, instance]
                    .iter()
                    .zip(&allowed)
                    .all(|(text, allowed)| allowed.as_ref().is_none_or(|a| a.contains(text)))
            };
            let start = random(15_000) as i64;
            let ranges = [None, Some((start, start + 1 + random(9_000) as i64))];
            let mut check = |raw: &RawData, held: &[Row], when: &str| {
                for (range, part) in ranges
                    .into_iter()
                    .flat_map(|range| [(range, None), (range, Some(&partition))])
                {
                    let read: Vec<&Row> = held
                        .iter()
                        .filter(|row| range.is_none_or(|(a, b)| a < row.2 && row.2 <= b))
                        .filter(|row| {
                            let id = sample(row, layout).labels.id;
                            part.is_none_or(|part| part.partition.holds(id))
                        })
                        .collect();
                    let kept = read.iter().filter(|row| keeps(row));
                    let expected = sorted(
                        kept.map(|(job, instance, t, v)| {
                            vec![
                                Value::Timestamp(*t),
                                Value::Utf8(job.as_str().into()),
                                Value::Utf8(instance.as_str().into()),
                                Value::Float64(*v),
                            ]
                        })
                        .collect(),
                    );
                    kept_some += usize::from(!expected.is_empty() && expected.len() < read.len());
                    kept_none += usize::from(expected.is_empty() && !read.is_empty());
                    let request = RawDataRequest {
                        time_range_ms: range,
                        schema: &schema,
                        predicates: &predicates,
                    };
                    for (parallelism, cached) in [(1, false), (4, false), (4, true)] {
                        let cache = RawReads::default();
                        // The cached selection answers the second read.
                        for _ in 0..2 {
                            let reads = cached.then_some(&cache);
                            let got = raw
                                .read_with(METRIC, &request, reads, part, parallelism)
                                .unwrap();
                            assert_eq!(
                                sorted(rows_of(&got.batches)),
                                expected,
                                "case {case} {when}, layout {layout}, {range:?}, partition {}, \
                                 parallelism {parallelism}, cached {cached}: {predicates:?}",
                                part.is_some()
                            );
                            assert_eq!(got.rows_in_time_range as usize, read.len());
                        }
                    }
                }
            };
            let append = |raw: &mut RawData, rows: &[Row]| {
                raw.append(&rows.iter().map(|r| sample(r, layout)).collect::<Vec<_>>());
            };
            let mut raw = RawData::for_metrics(&[METRIC.to_string()], 5_000);
            early.chunks(17).for_each(|rows| append(&mut raw, rows));
            check(&raw, &early, "open");
            raw.seal_through(15_000);
            check(&raw, &early, "compacted");
            append(&mut raw, &late);
            let all = [early, late].concat();
            check(&raw, &all, "with late rows");
            raw.seal_through(25_000);
            check(&raw, &all, "compacted again");
        }
        assert!(kept_some > 300 && kept_none > 30, "{kept_some} {kept_none}");
    }

    /// A read's verdicts cover its own chunks' series, not every series
    /// there is, and are allocated only when a series is judged: a small
    /// table's read does not pay for a large metric beside it.
    #[test]
    fn verdicts_cover_the_series_of_the_chunks_read() {
        let chunk = Chunk::from_samples(&label_layout(&table_rows()[0]).iter().collect::<Vec<_>>());
        let chunk = Arc::new(chunk.unwrap());
        for i in 0..10_000 {
            intern_pairs(&[("__name__", "t_many_others"), ("i", &format!("other{i}"))]);
        }
        let selection = LabelSelection::from_predicates(&table_schema(), &[text_is(1, &["a"])]);
        let verdicts = SeriesVerdicts::new(Arc::new(selection.unwrap()), chunk.series_ids_end);
        assert!(verdicts.by_id.get().is_none());
        assert!(chunk.select_by(&verdicts).is_some());
        let judged = verdicts.by_id.get().unwrap().len();
        assert!(chunk.series.iter().all(|s| (s.id as usize) < judged));
        assert!(judged + 10_000 <= crate::series_ids::interned_count());
        assert!(verdicts.lacks_by_id.get().is_none());
    }

    /// A read filtered by more labels than a selection holds loses no row:
    /// it returns at least the rows every predicate keeps (the executor
    /// drops the others), wherever each label is held.
    #[test]
    fn a_read_filtered_by_many_labels_loses_no_row() {
        const METRIC: &str = "t_many_labels";
        let names: Vec<String> = (0..70).map(|i| format!("l{i:02}")).collect();
        let columns = names.iter().map(|n| Field::plain(n, DataType::Utf8, false));
        let schema = Arc::new(Schema::with_time_index(
            std::iter::once(Field::plain("ts", DataType::Timestamp, false))
                .chain(columns)
                .chain([Field::plain("value", DataType::Float64, false)])
                .collect(),
            0,
            vec![],
        ));
        let predicates: Vec<_> = (1..=70).map(|c| text_is(c, &["x", "y"])).collect();
        // Row `r` holds `z`, which no predicate allows, in label `r % 70`
        // when `r` is a multiple of 3.
        let text = |r: usize, i: usize| match (r.is_multiple_of(3) && i == r % 70, (r + i) % 2) {
            (true, _) => "z",
            (_, 0) => "x",
            _ => "y",
        };
        let is_field: [fn(usize) -> bool; 6] = [
            |_| false,
            |_| true,
            |i| i >= 60,
            |i| i < 10,
            |i| i == 63,
            |i| i == 65,
        ];
        for (layout, is_field) in is_field.into_iter().enumerate() {
            let samples: Vec<RawSample> = (0..300)
                .map(|r| {
                    let held = |field: bool| {
                        let held = names
                            .iter()
                            .enumerate()
                            .filter(move |(i, _)| is_field(*i) == field);
                        held.map(move |(i, name)| (name.as_str(), text(r, i)))
                    };
                    RawSample {
                        labels: intern_pairs(
                            &std::iter::once(("__name__", METRIC))
                                .chain(held(false))
                                .collect::<Vec<_>>(),
                        ),
                        timestamp_ms: 1 + r as i64 * 50,
                        value: r as f64,
                        fields: held(true)
                            .map(|(name, text)| (crate::series_ids::intern_name(name), text.into()))
                            .collect(),
                    }
                })
                .collect();
            let mut raw = RawData::for_metrics(&[METRIC.to_string()], 5_000);
            raw.append(&samples);
            let request = RawDataRequest {
                time_range_ms: None,
                schema: &schema,
                predicates: &predicates,
            };
            let read = raw.read_with(METRIC, &request, None, None, 3).unwrap();
            let mut returned: Vec<f64> = rows_of(&read.batches)
                .iter()
                .map(|row| match row[71] {
                    Value::Float64(value) => value,
                    ref other => panic!("{other:?}"),
                })
                .collect();
            let dropped = 300 - returned.len();
            returned.retain(|r| !(*r as usize).is_multiple_of(3));
            let kept: Vec<f64> = (0..300).filter(|r| r % 3 != 0).map(|r| r as f64).collect();
            assert_eq!(returned, kept, "layout {layout}");
            assert!(
                dropped > 0,
                "layout {layout}: the first labels select nothing"
            );
        }
    }

    /// Eviction drops the panes ending at or before the cutoff, keeps the
    /// pane the cutoff falls in, and no read returns a sample at or
    /// before the cutoff: a read of a range starting before it fails (its
    /// window would be partial), a read of every sample returns the kept
    /// ones.
    #[test]
    fn evicts_whole_panes() {
        let schema = schema();
        let all: Vec<RawSample> = samples().into_iter().flatten().collect();
        let mut raw = RawData::for_metrics(&["m_store_test".to_string()], 5_000);
        raw.append(&all);
        let bytes_before = raw.bytes();
        raw.evict_through("m_store_test", 12_000);
        let ends: Vec<i64> = raw.by_metric["m_store_test"]
            .panes
            .keys()
            .copied()
            .collect();
        assert_eq!(ends, [15_000, 20_000, 25_000, 30_000]);
        assert!(raw.bytes() < bytes_before);
        let kept: Vec<RawSample> = all
            .iter()
            .filter(|s| s.timestamp_ms > 12_000)
            .cloned()
            .collect();
        for range in [None, Some((12_000, 14_000))] {
            assert_eq!(
                sorted(read_rows(&raw, &schema, range, None)),
                sorted(row_read(&kept, &schema, range)),
            );
        }
        let request = RawDataRequest {
            time_range_ms: Some((0, 14_000)),
            schema: &schema,
            predicates: &[],
        };
        assert!(raw.read("m_store_test", &request, None, None).is_err());
    }

    /// A view read returns exactly the stored windows that tile the
    /// requested range, and fails when they do not.
    #[test]
    fn view_reads_select_the_windows_tiling_the_range() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view", "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let mut views = ViewStore::default().with_stream_start(Some(0));
        for end in [10, 20, 30, 40] {
            views.append(&view, (end - 10, end), Vec::new()).unwrap();
        }
        let context = RunContext::new(
            asap_executor::runtime::Scope::Query {
                evaluation_time_ms: 40,
            },
            asap_executor::runtime::Limits::default(),
        )
        .unwrap();
        let schema = schema();
        for (range, tiled) in [
            ((10, 30), true),
            ((0, 40), true),
            ((30, 40), true),
            ((5, 30), false),
            ((10, 35), false),
            ((40, 50), false),
            // With the stream start declared, there is no data before the
            // first window: a range reaching back past it reads the rows
            // that exist (PromQL semantics while a window fills), and one
            // wholly before it is empty.
            ((-20, 20), true),
            ((-10, 0), true),
            ((-5, 25), false),
        ] {
            let request = MaterializedViewRequest {
                time_range_ms: range,
                schema: &schema,
            };
            assert_eq!(
                views.read(&view, &request, context.clone()).is_ok(),
                tiled,
                "{range:?}"
            );
        }
        // Without a declared stream start, or after a restart (the samples
        // before it are gone), windows before the first may have had data:
        // a range reaching back past it is missing data.
        let mut undeclared = ViewStore::default();
        undeclared.append(&view, (0, 10), Vec::new()).unwrap();
        views.restarted();
        for views in [&undeclared, &views] {
            let request = MaterializedViewRequest {
                time_range_ms: (-20, 10),
                schema: &schema,
            };
            assert!(views.read(&view, &request, context.clone()).is_err());
        }
    }

    /// Every window of a view keys its text columns into one shared values
    /// array: a series identity is stored once per view, the rows read back
    /// unchanged, and a series first seen in a later window is added
    /// without changing the earlier windows' rows.
    #[test]
    fn view_windows_share_one_copy_of_each_text() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view", "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let schema = schema();
        // Identities of 200 bytes: one copy of 101 of them is 20 KB.
        let identity = |s: usize| {
            format!(
                r#"{{"__name__":"data","instance":"host-{s:04}","pad":"{}"}}"#,
                "x".repeat(155)
            )
        };
        let window = |end: i64, series: usize| -> Vec<Vec<Value>> {
            (0..series)
                .map(|s| {
                    vec![
                        Value::Timestamp(end),
                        Value::Float64(s as f64),
                        Value::Utf8(identity(s).into()),
                        Value::Utf8(format!("job-{}", s % 3).into()),
                    ]
                })
                .collect()
        };
        let mut views = ViewStore::default();
        let mut appended = Vec::new();
        for (end, series) in [(10, 100), (20, 100), (30, 101)] {
            let rows = window(end, series);
            views
                .append(
                    &view,
                    (end - 10, end),
                    vec![Batch::try_new(schema.clone(), rows.clone()).unwrap()],
                )
                .unwrap();
            appended.push(rows);
        }
        let stored = &views.by_view[&1];
        for (window, rows) in stored.iter().zip(&appended) {
            assert_eq!(
                format!("{:?}", window.batches()[0].to_rows()),
                format!("{rows:?}")
            );
        }
        let values = |window: &ViewWindow, column: usize| {
            window.batches()[0]
                .column(column)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .unwrap()
                .values()
                .clone()
        };
        // The first two windows share one values array per text column;
        // the third, with a new series, holds the grown one.
        for column in [2, 3] {
            assert!(Arc::ptr_eq(
                &values(&stored[0], column),
                &values(&stored[1], column)
            ));
        }
        assert_eq!(values(&stored[2], 2).len(), 101);
        // A window adds its rows' columns and keys, not a copy of the
        // identities.
        let identities: usize = (0..101).map(|s| identity(s).len()).sum();
        let one_window = views.bytes();
        views
            .append(
                &view,
                (30, 40),
                vec![Batch::try_new(schema.clone(), window(40, 101)).unwrap()],
            )
            .unwrap();
        let added = views.bytes() - one_window;
        assert!(
            added < identities / 2,
            "a window added {added} bytes; identities are {identities}"
        );
    }

    /// A window split by series keeps one batch per part; each part's text
    /// columns share that part's texts across windows, holding only the
    /// part's own series, so a run charged per batch read is not charged a
    /// whole view's texts once per part.
    #[test]
    fn split_window_parts_keep_their_own_shared_texts() {
        let view: MaterializedView = serde_json::from_value(serde_json::json!({
            "node_id": 1,
            "refresh": "on_first_read",
            "plan_id": "test-plan",
            "view_state_key": {"definition_id": "test-view", "window": null,
                "logical_properties": {"parameters": null}},
            "coverage": {"definition_id": "test-view", "selection": []},
            "inputs": {"materialized_views": []},
            "retention_ms": 1_000_000,
        }))
        .unwrap();
        let schema = schema();
        let part = |end: i64, series: std::ops::Range<usize>| {
            let rows = series
                .map(|s| {
                    vec![
                        Value::Timestamp(end),
                        Value::Float64(s as f64),
                        Value::Utf8(format!("series-{s}").into()),
                        Value::Utf8(format!("job-{}", s % 3).into()),
                    ]
                })
                .collect();
            Batch::try_new(schema.clone(), rows).unwrap()
        };
        let mut views = ViewStore::default();
        for end in [10, 20] {
            views
                .append(
                    &view,
                    (end - 10, end),
                    vec![part(end, 0..50), part(end, 50..100)],
                )
                .unwrap();
        }
        let identities = |window: &ViewWindow, part: usize| {
            window.batches()[part]
                .column(2)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .unwrap()
                .values()
                .clone()
        };
        let stored = &views.by_view[&1];
        for part in [0, 1] {
            assert_eq!(identities(&stored[0], part).len(), 50);
            assert!(Arc::ptr_eq(
                &identities(&stored[0], part),
                &identities(&stored[1], part)
            ));
        }
    }

    /// A query-time result at a time the watermark has passed is computed
    /// once and then read; one past the watermark is not kept; a failed
    /// computation is not kept; results more than the retention behind the
    /// watermark are dropped and their bytes released.
    #[test]
    fn query_time_results_are_computed_once_and_expire() {
        let results = QueryTimeResults::<()>::new(10_000, usize::MAX);
        let ok = || Ok::<_, ()>(Vec::new());
        let watermark = Some(1_000);
        results.get_or_compute(7, 1_000, watermark, ok).unwrap();
        results.get_or_compute(7, 1_000, watermark, ok).unwrap();
        assert_eq!((results.computes(), results.hits()), (1, 1));
        // Past the watermark (a client's far-future time): not kept.
        results.get_or_compute(7, 99_000, watermark, ok).unwrap();
        results.get_or_compute(7, 99_000, watermark, ok).unwrap();
        assert_eq!((results.computes(), results.len()), (3, 1));
        assert!(results
            .get_or_compute(8, 1_000, watermark, || Err(()))
            .is_err());
        assert_eq!(results.len(), 1);
        results.get_or_compute(8, 1_000, watermark, ok).unwrap();
        assert_eq!(results.len(), 2);
        // Retention counts back from the watermark, not from client times.
        results.get_or_compute(7, 11_000, Some(11_000), ok).unwrap();
        assert_eq!(results.len(), 3);
        results.get_or_compute(7, 11_001, Some(11_001), ok).unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results.bytes(), 0);
    }

    /// A node's result under one binding of an intent's holes is kept
    /// apart from its result under another binding and from its unbound
    /// result at the same time: each is computed once, and a run reads
    /// only its own binding's.
    #[test]
    fn bound_results_are_keyed_by_their_binding() {
        let results = QueryTimeResults::<()>::new(10_000, usize::MAX);
        let watermark = Some(1_000);
        let rows = |n: usize| {
            move || {
                let schema = Arc::new(Schema::new(vec![Field::plain(
                    "value",
                    asap_executor::planner::ir::schema::DataType::Float64,
                    false,
                )]));
                let values = vec![vec![Value::Float64(1.0)]; n];
                Ok::<_, ()>(vec![Batch::try_new(schema, values).unwrap()])
            }
        };
        let unbound = results
            .get_or_compute(7, 1_000, watermark, rows(1))
            .unwrap();
        let a = results
            .get_or_compute_bound(7, 1_000, 11, watermark, rows(2))
            .unwrap();
        let b = results
            .get_or_compute_bound(7, 1_000, 22, watermark, rows(3))
            .unwrap();
        let a_again = results
            .get_or_compute_bound(7, 1_000, 11, watermark, || panic!("recomputed"))
            .unwrap();
        let rows_of = |r: &Arc<Vec<Batch>>| r[0].num_rows();
        assert_eq!(
            (
                rows_of(&unbound),
                rows_of(&a),
                rows_of(&b),
                rows_of(&a_again)
            ),
            (1, 2, 3, 2)
        );
        assert_eq!(
            (results.computes(), results.hits(), results.len()),
            (3, 1, 3)
        );
    }

    /// Runs waiting for a result being computed get its value, or its
    /// failure, without computing it themselves.
    #[test]
    fn waiters_share_the_computers_result_or_failure() {
        for fails in [false, true] {
            let results = Arc::new(QueryTimeResults::<&'static str>::new(10_000, usize::MAX));
            let (started, wait_started) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let computer = {
                let results = results.clone();
                std::thread::spawn(move || {
                    results.get_or_compute(1, 0, Some(0), || {
                        started.send(()).unwrap();
                        released.recv().unwrap();
                        if fails {
                            Err("failed")
                        } else {
                            Ok(Vec::new())
                        }
                    })
                })
            };
            wait_started.recv().unwrap();
            let waiter = {
                let results = results.clone();
                std::thread::spawn(move || {
                    results.get_or_compute(1, 0, Some(0), || panic!("the waiter computed"))
                })
            };
            // Let the waiter block on the entry before the result is set.
            std::thread::sleep(std::time::Duration::from_millis(100));
            release.send(()).unwrap();
            let (first, second) = (computer.join().unwrap(), waiter.join().unwrap());
            assert_eq!(first.is_err(), fails);
            assert_eq!(second.is_err(), fails);
            assert_eq!(results.computes(), 1);
            assert_eq!(results.len(), usize::from(!fails));
        }
    }

    /// A label column holds one dictionary entry per distinct value of the
    /// label in the chunk, not one per series, and a series without the
    /// label reads `''`.
    #[test]
    fn a_label_column_has_one_entry_per_distinct_value() {
        let series = [
            intern_pairs(&[("__name__", "m_label_entries"), ("job", "a"), ("i", "1")]),
            intern_pairs(&[("__name__", "m_label_entries"), ("job", "a"), ("i", "2")]),
            intern_pairs(&[("__name__", "m_label_entries"), ("job", "b"), ("i", "3")]),
            intern_pairs(&[("__name__", "m_label_entries"), ("i", "4")]),
        ];
        let chunk =
            Chunk::new((0..12).map(|row| (series[row % 4], row as i64, row as f64))).unwrap();
        let column = chunk.column(&ColumnKind::Label("job".into())).unwrap();
        let dictionary = column.as_any().downcast_ref::<TextColumn>().unwrap();
        assert_eq!(dictionary.values().len(), 3);
        let texts: Vec<&str> = (0..12).map(|row| text_at(dictionary, row)).collect();
        assert_eq!(
            texts,
            ["a", "a", "b", "", "a", "a", "b", "", "a", "a", "b", ""]
        );
    }
}
