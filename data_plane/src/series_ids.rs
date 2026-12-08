//! Series interning: each label set is mapped to one shared [`Series`], with
//! a `u32` id, once, when Remote Write delivers it, and its identity text
//! (the canonical JSON of its labels) is computed then. The raw store's
//! chunks hold each row's series as an index into their series, and the
//! metric is read from the series, so no stage builds, hashes or compares a
//! label map per sample.
//!
//! The interner is process-wide: ids are the same for a label set whichever
//! request, worker or query thread meets it. It never forgets a series, so
//! a series is a `&'static Series`: holding or passing one on (once per
//! sample, from decode through ingestion to the raw store) writes no
//! reference count shared between threads.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hasher};
use std::ops::Deref;
use std::sync::{Arc, OnceLock, RwLock};

use ahash::RandomState;

/// One label set, interned.
#[derive(Debug)]
pub struct Series {
    /// The series' id, dense from 0 in the order series are first seen.
    pub id: u32,
    /// The `__name__` label (empty without one).
    pub metric: Arc<str>,
    /// The canonical JSON of every label, `__name__` included: the series
    /// identity column of a raw-data read, computed once when interned.
    pub identity: Arc<str>,
    /// Shared with every query result row of this series.
    labels: Arc<BTreeMap<String, String>>,
    /// Each label's name ([`intern_name`]) and its value's process-wide id
    /// (equal texts share one id), sorted by name: a raw-data read builds a label
    /// column over the label's distinct values with no text lookup or copy
    /// per series.
    value_ids: Box<[(&'static str, u32)]>,
}

impl Series {
    /// The id of this series' value of the label `name`, an interned name
    /// ([`intern_name`]; compared by address); `None` without the label.
    pub fn value_id(&self, name: &'static str) -> Option<u32> {
        self.value_ids
            .iter()
            .find(|(n, _)| std::ptr::eq(*n, name))
            .map(|&(_, id)| id)
    }

    /// The label set, shared: a query result row of this series holds it
    /// without copying.
    pub fn labels(&self) -> &Arc<BTreeMap<String, String>> {
        &self.labels
    }
}

impl Deref for Series {
    type Target = BTreeMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.labels
    }
}

impl PartialEq for Series {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for Series {}

impl PartialOrd for Series {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Series {
    /// By labels, as Prometheus orders series.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        if self.id == other.id {
            return std::cmp::Ordering::Equal;
        }
        self.labels.cmp(&other.labels)
    }
}

impl std::hash::Hash for Series {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u32(self.id);
    }
}

#[derive(Default)]
struct Interner {
    /// Series ids by label-set hash; a hash collision lists several.
    by_hash: ahash::HashMap<u64, Vec<u32>>,
    /// Series ids by identity text, for reading a query result's series
    /// back without parsing its JSON.
    by_identity: ahash::HashMap<Arc<str>, u32>,
    series: Vec<&'static Series>,
    /// Label value ids by text, over every label name: equal texts share
    /// one id. Never forgets a value.
    value_ids: ahash::HashMap<Box<str>, u32>,
    /// One shared `metric` text per metric name, so the series of one
    /// metric hold the same `Arc` and per-sample code compares it by
    /// address.
    metrics: ahash::HashMap<Box<str>, Arc<str>>,
}

fn interner() -> &'static RwLock<Interner> {
    static INTERNER: OnceLock<RwLock<Interner>> = OnceLock::new();
    INTERNER.get_or_init(|| RwLock::new(Interner::default()))
}

/// Fixed seeds, so a label set hashes (and shards) the same in every run.
fn hasher() -> ahash::AHasher {
    RandomState::with_seeds(0x5eed_0001, 0x5eed_0002, 0x5eed_0003, 0x5eed_0004).build_hasher()
}

/// The hash of `pairs`, sorted by name: each name and value with its
/// length, so a byte moving across a boundary changes the hash.
fn hash_sorted<'a>(pairs: impl Iterator<Item = (&'a str, &'a str)>) -> u64 {
    let mut hasher = hasher();
    for (name, value) in pairs {
        hasher.write_usize(name.len());
        hasher.write(name.as_bytes());
        hasher.write_usize(value.len());
        hasher.write(value.as_bytes());
    }
    hasher.finish()
}

/// The series of the label pairs `pairs`, in any order (Remote Write sends
/// them sorted by name); interned on first sight.
pub fn intern_pairs<N: AsRef<str>, V: AsRef<str>>(pairs: &[(N, V)]) -> &'static Series {
    let mut sorted: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(n, v)| (n.as_ref(), v.as_ref()))
        .collect();
    if !sorted.windows(2).all(|w| w[0].0 <= w[1].0) {
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
    }
    let hash = hash_sorted(sorted.iter().copied());
    let matches = |series: &Series| {
        series.labels.len() == sorted.len()
            && series
                .labels
                .iter()
                .zip(&sorted)
                .all(|((n, v), (name, value))| n == name && v == value)
    };
    {
        let interner = interner().read().expect("interner lock");
        for &id in interner.by_hash.get(&hash).into_iter().flatten() {
            let series = interner.series[id as usize];
            if matches(series) {
                return series;
            }
        }
    }
    let mut interner = interner().write().expect("interner lock");
    for &id in interner.by_hash.get(&hash).into_iter().flatten() {
        let series = interner.series[id as usize];
        if matches(series) {
            return series;
        }
    }
    let labels: BTreeMap<String, String> = sorted
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    let id = u32::try_from(interner.series.len()).expect("fewer than 2^32 series");
    let value_ids: Box<[(&'static str, u32)]> = sorted
        .iter()
        .map(|(name, value)| {
            let next = u32::try_from(interner.value_ids.len()).expect("fewer than 2^32 values");
            let value_id = match interner.value_ids.get(*value) {
                Some(&known) => known,
                None => {
                    interner.value_ids.insert((*value).into(), next);
                    next
                }
            };
            (intern_name(name), value_id)
        })
        .collect();
    let name = labels.get("__name__").map_or("", String::as_str);
    let metric = match interner.metrics.get(name) {
        Some(shared) => shared.clone(),
        None => {
            let shared: Arc<str> = name.into();
            interner.metrics.insert(name.into(), shared.clone());
            shared
        }
    };
    // Never freed: the interner keeps every series.
    let series: &'static Series = Box::leak(Box::new(Series {
        id,
        metric,
        identity: serde_json::to_string(&labels)
            .expect("labels serialize")
            .into(),
        labels: Arc::new(labels),
        value_ids,
    }));
    interner.series.push(series);
    interner.by_hash.entry(hash).or_default().push(id);
    interner.by_identity.insert(series.identity.clone(), id);
    series
}

/// The interned series whose identity text is `identity`, if one is: a
/// query result row of an input series, rather than one whose labels the
/// query changed.
pub fn by_identity(identity: &str) -> Option<&'static Series> {
    let interner = interner().read().expect("interner lock");
    let id = *interner.by_identity.get(identity)?;
    Some(interner.series[id as usize])
}

/// The ids ([`Series::value_id`]) of those of `texts` that some interned
/// series holds as a label value; no series interned so far holds the
/// others.
pub fn value_ids_of<'a>(texts: impl IntoIterator<Item = &'a String>) -> ahash::HashSet<u32> {
    let interner = interner().read().expect("interner lock");
    texts
        .into_iter()
        .filter_map(|text| interner.value_ids.get(text.as_str()).copied())
        .collect()
}

/// The number of series interned so far, over every metric.
pub fn interned_count() -> usize {
    interner().read().expect("interner lock").series.len()
}

/// The number of series of `metric` interned so far (a scan of every
/// series: for tests and benches).
pub fn interned_count_of(metric: &str) -> usize {
    let interner = interner().read().expect("interner lock");
    interner
        .series
        .iter()
        .filter(|series| &*series.metric == metric)
        .count()
}

/// `name` as a `&'static str`, one copy per distinct name: a table row's
/// field names ([`crate::store::RawSample::fields`]). Never forgets a name.
pub fn intern_name(name: &str) -> &'static str {
    static NAMES: OnceLock<RwLock<ahash::HashSet<&'static str>>> = OnceLock::new();
    let names = NAMES.get_or_init(RwLock::default);
    if let Some(&known) = names.read().expect("names lock").get(name) {
        return known;
    }
    let mut names = names.write().expect("names lock");
    if let Some(&known) = names.get(name) {
        return known;
    }
    let leaked: &'static str = Box::leak(name.into());
    names.insert(leaked);
    leaked
}

/// A series' label set, shared by every row and answer that carries it.
pub type Labels = Arc<BTreeMap<String, String>>;

/// The labels of a query result series whose identity text is `identity`
/// and that is not an input series (the query changed its labels, e.g.
/// `max_over_time` drops `__name__`): parsed once and shared by every
/// result row and cached answer of that series. Never forgets a label
/// set, as the interner never forgets a series.
pub fn result_labels(identity: &str) -> Result<Labels, serde_json::Error> {
    static RESULT_LABELS: OnceLock<RwLock<ahash::HashMap<Arc<str>, Labels>>> = OnceLock::new();
    let table = RESULT_LABELS.get_or_init(RwLock::default);
    if let Some(labels) = table.read().expect("result labels lock").get(identity) {
        return Ok(labels.clone());
    }
    let labels: Labels = Arc::new(serde_json::from_str(identity)?);
    Ok(table
        .write()
        .expect("result labels lock")
        .entry(identity.into())
        .or_insert(labels)
        .clone())
}

/// The labels of the series whose identity text is `identity`: an
/// interned series' own (no parse), else parsed once ([`result_labels`]);
/// `None` when `identity` is not a label set's JSON.
pub fn labels_of_identity(identity: &str) -> Option<Arc<BTreeMap<String, String>>> {
    match by_identity(identity) {
        Some(series) => Some(series.labels().clone()),
        None => result_labels(identity).ok(),
    }
}
