//! How a SQL table's rows are stored (deployment configuration,
//! `--table-layouts`): which of its columns form its **series key**.
//!
//! A table's rows arrive as Remote Write samples, one per row: the
//! series `{__name__=<table>, <column>=<text>, ..}` with the row's `value`.
//! Without a layout every label is part of the series, so a table whose
//! rows each carry a distinct label value (a packet's `src_ip`) becomes one
//! series per row. With a layout, only the key columns' labels (and
//! `__name__`) form the series; every other label is a **field** of the
//! row, stored as a column inside the series' chunks ([`crate::store`]).
//!
//! ```json
//! {"packets": {"series_key": ["src_p16"]}}
//! ```
//!
//! Metrics, and tables without a layout, keep one series per label set.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

/// The series key of each table that declares one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct TableLayouts {
    by_table: BTreeMap<String, TableLayout>,
}

/// One table's layout.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableLayout {
    /// The columns whose values form a row's series; may be empty (the
    /// whole table is one series).
    pub series_key: Vec<String>,
}

impl TableLayouts {
    /// Parses and checks a layouts file: a key column is never `__name__`
    /// or `value`, nor named twice.
    pub fn from_json(text: &str) -> anyhow::Result<Self> {
        let layouts: Self = serde_json::from_str(text)?;
        for (table, layout) in &layouts.by_table {
            let mut seen = BTreeSet::new();
            for column in &layout.series_key {
                anyhow::ensure!(
                    column != "__name__" && column != "value",
                    "table {table}: `{column}` cannot be a series key column"
                );
                anyhow::ensure!(
                    seen.insert(column.as_str()),
                    "table {table}: series key column `{column}` named twice"
                );
            }
        }
        Ok(layouts)
    }

    pub fn get(&self, table: &str) -> Option<&TableLayout> {
        self.by_table.get(table)
    }

    pub fn is_empty(&self) -> bool {
        self.by_table.is_empty()
    }

    /// A row's Remote Write label pairs split into its series key
    /// (`__name__` and the key columns' labels) and its fields (every other
    /// label), each in the order given. A metric, or a table without a
    /// layout: every pair is in the key.
    pub fn split<'a>(
        &self,
        pairs: &[(&'a str, &'a str)],
    ) -> (Vec<(&'a str, &'a str)>, Vec<(&'a str, &'a str)>) {
        let metric = pairs
            .iter()
            .find(|(name, _)| *name == "__name__")
            .map(|(_, value)| *value);
        let Some(layout) = metric.and_then(|metric| self.by_table.get(metric)) else {
            return (pairs.to_vec(), Vec::new());
        };
        pairs.iter().partition(|(name, _)| {
            *name == "__name__" || layout.series_key.iter().any(|key| key == name)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A layouts file names each table's series key columns, in order; an
    /// empty key is allowed.
    #[test]
    fn parses_each_tables_series_key() {
        let layouts = TableLayouts::from_json(
            r#"{"packets": {"series_key": ["src_p16", "proto"]}, "auth": {"series_key": []}}"#,
        )
        .unwrap();
        assert_eq!(
            layouts.get("packets").unwrap().series_key,
            ["src_p16", "proto"]
        );
        assert!(layouts.get("auth").unwrap().series_key.is_empty());
        assert!(layouts.get("flows").is_none());
    }

    /// `__name__`, `value`, a column named twice and an unknown setting are
    /// refused.
    #[test]
    fn refuses_bad_layouts() {
        for text in [
            r#"{"t": {"series_key": ["__name__"]}}"#,
            r#"{"t": {"series_key": ["value"]}}"#,
            r#"{"t": {"series_key": ["a", "a"]}}"#,
            r#"{"t": {"series_key": ["a"], "sort": "a"}}"#,
            r#"{"t": ["a"]}"#,
        ] {
            assert!(TableLayouts::from_json(text).is_err(), "{text}");
        }
    }

    /// A declared table's row: `__name__` and the key labels form its
    /// series, the other labels are fields (a missing key label is simply
    /// absent); a metric's labels and an undeclared table's all stay in
    /// the key.
    #[test]
    fn splits_a_rows_labels_into_series_key_and_fields() {
        let layouts =
            TableLayouts::from_json(r#"{"packets": {"series_key": ["src_p16"]}}"#).unwrap();
        let row = [
            ("__name__", "packets"),
            ("dst_ip", "3"),
            ("src_ip", "65538"),
            ("src_p16", "1"),
        ];
        assert_eq!(
            layouts.split(&row),
            (
                vec![("__name__", "packets"), ("src_p16", "1")],
                vec![("dst_ip", "3"), ("src_ip", "65538")]
            )
        );
        let no_key = [("__name__", "packets"), ("src_ip", "7")];
        assert_eq!(
            layouts.split(&no_key),
            (vec![("__name__", "packets")], vec![("src_ip", "7")])
        );
        for other in [
            vec![("__name__", "up"), ("instance", "a"), ("src_p16", "1")],
            vec![("__name__", "flows"), ("host", "h"), ("user", "u")],
            vec![("job", "j")],
        ] {
            assert_eq!(layouts.split(&other), (other.clone(), vec![]));
        }
    }
}
