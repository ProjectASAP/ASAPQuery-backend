//! Binds an intent query's holes: replaces the placeholder literals the
//! planner put in its plan with the values bound this round, in a copy of
//! the plan's DAG (the SIL contract's binding procedure, step 2).
//!
//! A hole in an IN-list is planned as `col IN (p_0, .., p_n-1)`, or, after
//! the planner's rollup compensation, `col = p_0 OR .. OR col = p_n-1`;
//! either becomes `col IN (v_1, .., v_m)` with the bound values (`m` may
//! differ from `n`). A hole in a comparison holds one placeholder, replaced
//! by the one bound value. The rewrite works on the DAG's serialized form,
//! so it reaches every expression of a node (Scan predicates, Filter and
//! Join predicates, a summary build's filter, selection properties)
//! without naming each operator; a placeholder left in a form it does not
//! know is an error rather than a silently empty answer.

use std::collections::{BTreeSet, HashSet};

use asap_executor::planner::ir::scalar::expr_ir::ScalarValue;
use asap_executor::planner::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

/// Where a hole sits in its query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotPosition {
    /// `col IN $Y`: any number of values.
    InList,
    /// `col > $T`: exactly one value.
    Comparison,
}

/// One hole of a query and the values bound to it this round.
#[derive(Debug, Clone, PartialEq)]
pub struct SlotBinding {
    pub position: SlotPosition,
    /// The literals the planner put in the plan for this hole.
    pub placeholders: Vec<ScalarValue>,
    /// The bound values, as the upstream answer's text; each is converted
    /// to its placeholders' type.
    pub values: BTreeSet<String>,
}

/// A copy of `dag` (serialized) with every slot's placeholders replaced by its bound
/// values, and the nodes whose contents changed. Fails when a bound value
/// does not convert to its placeholders' type, a comparison is bound to
/// other than one value, or a placeholder is left in a form not rewritten.
pub fn bind(
    dag: &Json,
    slots: &[SlotBinding],
) -> Result<(PhysicalASAPDAG, BTreeSet<PhysicalASAPNodeId>), String> {
    let mut json = dag.clone();
    let mut changed = BTreeSet::new();
    for slot in slots {
        let prepared = PreparedSlot::new(slot)?;
        let nodes = json["nodes"]
            .as_array_mut()
            .ok_or("the plan has no node list")?;
        for node in nodes {
            if prepared.rewrite(node)? {
                let id = serde_json::from_value(node["id"].clone())
                    .map_err(|e| format!("a node id: {e}"))?;
                changed.insert(id);
            }
        }
        // The edges, and anything else the plan holds beside its nodes
        // (each node is checked above); this also checks that no
        // placeholder is left anywhere.
        let fields = json.as_object_mut().ok_or("the plan is not an object")?;
        for (_, field) in fields.iter_mut().filter(|(name, _)| *name != "nodes") {
            prepared.rewrite(field)?;
        }
    }
    let bound = serde_json::from_value(json).map_err(|e| format!("the bound plan: {e}"))?;
    Ok((bound, changed))
}

/// Rewrites `json` (any serialized part of a plan) for `slot`; whether it
/// changed. Fails as [`bind`] does, a placeholder left over included.
pub fn bind_json(json: &mut Json, slot: &SlotBinding) -> Result<bool, String> {
    PreparedSlot::new(slot)?.rewrite(json)
}

/// A slot ready to rewrite plan parts: its placeholders and bound values
/// as JSON, checked once (preparing a slot of thousands of placeholders
/// costs milliseconds; [`bind`] prepares each slot once for every node).
pub struct PreparedSlot {
    rewrite: Rewrite,
}

impl PreparedSlot {
    /// Fails as [`bind_json`] does for a slot with no placeholders, a value
    /// not of their type, or a comparison bound to other than one value.
    pub fn new(slot: &SlotBinding) -> Result<Self, String> {
        if slot.placeholders.is_empty() {
            return Err("the slot has no placeholders".into());
        }
        let placeholders: Vec<Json> = slot
            .placeholders
            .iter()
            .map(|p| serde_json::to_value(p).map_err(|e| e.to_string()))
            .collect::<Result<_, _>>()?;
        let values = bound_values(slot)?;
        if slot.position == SlotPosition::Comparison && values.len() != 1 {
            return Err(format!(
                "a comparison hole takes exactly one value, not {} ({:?})",
                values.len(),
                slot.values
            ));
        }
        Ok(Self {
            rewrite: Rewrite::new(&placeholders, values, slot.position),
        })
    }

    /// Rewrites `json` (any serialized part of a plan) for this slot;
    /// whether it changed. Fails as [`bind`] does on a placeholder left
    /// over.
    pub fn rewrite(&self, json: &mut Json) -> Result<bool, String> {
        let changed = self.rewrite.apply(json);
        if let Some(left) = self.rewrite.find(json) {
            return Err(format!(
                "placeholder {left} is left in a form the binding does not rewrite"
            ));
        }
        Ok(changed)
    }
}

/// The slot's values as JSON scalars of its placeholders' type.
fn bound_values(slot: &SlotBinding) -> Result<Vec<Json>, String> {
    let bad = |value: &str, kind: &str| format!("bound value {value:?} is not a {kind}");
    slot.values
        .iter()
        .map(|value| {
            let scalar = match &slot.placeholders[0] {
                ScalarValue::Utf8(_) => ScalarValue::Utf8(value.clone()),
                ScalarValue::Int64(_) => {
                    ScalarValue::Int64(parse_integer(value).ok_or_else(|| bad(value, "integer"))?)
                }
                ScalarValue::Timestamp(_) => ScalarValue::Timestamp(
                    parse_integer(value).ok_or_else(|| bad(value, "timestamp"))?,
                ),
                ScalarValue::Float64(_) => {
                    ScalarValue::Float64(value.parse().map_err(|_| bad(value, "number"))?)
                }
                other => return Err(format!("a hole of type {other:?} cannot be bound")),
            };
            serde_json::to_value(scalar).map_err(|e| e.to_string())
        })
        .collect()
}

/// `text` as an integer: `12`, or a whole float such as `12` printed as `12.0`.
fn parse_integer(text: &str) -> Option<i64> {
    text.parse().ok().or_else(|| {
        let float: f64 = text.parse().ok()?;
        (float.fract() == 0.0 && float.abs() < 9.0e15).then_some(float as i64)
    })
}

/// One slot's rewrite of serialized plan parts.
struct Rewrite {
    /// The placeholders' JSON text: a plan part is looked up here, not
    /// compared with each placeholder (a slot may hold thousands, and a
    /// plan holds every query's).
    placeholders: HashSet<String>,
    /// The text of each `Utf8` placeholder.
    placeholder_texts: HashSet<String>,
    values: Vec<Json>,
    position: SlotPosition,
}

impl Rewrite {
    fn new(placeholders: &[Json], values: Vec<Json>, position: SlotPosition) -> Self {
        Self {
            placeholders: placeholders.iter().map(Json::to_string).collect(),
            placeholder_texts: placeholders
                .iter()
                .filter_map(|p| p.get("Utf8").and_then(Json::as_str))
                .map(str::to_string)
                .collect(),
            values,
            position,
        }
    }

    /// Whether `json` is one of the placeholders. A serialized scalar is a
    /// bare JSON scalar or a one-field object holding one (`{"Utf8": ..}`),
    /// so anything deeper is not looked up.
    fn is_placeholder(&self, json: &Json) -> bool {
        let shallow = match json {
            Json::Object(fields) => {
                fields.len() == 1
                    && fields
                        .values()
                        .all(|value| !value.is_object() && !value.is_array())
            }
            Json::Array(_) => false,
            _ => true,
        };
        shallow && self.placeholders.contains(&json.to_string())
    }

    /// Whether `json` is one of the placeholders, bare (`Some(false)`) or as
    /// a literal expression (`Some(true)`).
    fn placeholder(&self, json: &Json) -> Option<bool> {
        if self.is_placeholder(json) {
            return Some(false);
        }
        let literal = json.as_object().filter(|o| o.len() == 1)?.get("Literal")?;
        self.is_placeholder(literal).then_some(true)
    }

    /// The values, bare or as literal expressions.
    fn values(&self, literal: bool) -> Vec<Json> {
        self.values
            .iter()
            .map(|value| match literal {
                true => serde_json::json!({ "Literal": value }),
                false => value.clone(),
            })
            .collect()
    }

    /// `col = p_0 OR .. OR col = p_n-1`'s column side, when `json` is one.
    fn disjunction_column(&self, json: &Json) -> Option<Json> {
        let terms = json
            .as_object()
            .filter(|o| o.len() == 1)?
            .get("BoolOr")?
            .as_array()?;
        let mut column: Option<&Json> = None;
        for term in terms {
            let compare = term.as_object().filter(|o| o.len() == 1)?.get("Compare")?;
            if compare.get("op")? != "Eq" {
                return None;
            }
            let (left, right) = (compare.get("left")?, compare.get("right")?);
            let other = match (self.placeholder(left), self.placeholder(right)) {
                (None, Some(true)) => left,
                (Some(true), None) => right,
                _ => return None,
            };
            if column.is_some_and(|c| c != other) {
                return None;
            }
            column = Some(other);
        }
        column.cloned()
    }

    /// Rewrites every placeholder form in `json`; whether any was.
    fn apply(&self, json: &mut Json) -> bool {
        if self.position == SlotPosition::InList {
            if let Some(column) = self.disjunction_column(json) {
                *json = serde_json::json!({"InList": {
                    "expr": column,
                    "list": self.values(true),
                    "negated": false,
                }});
                return true;
            }
            if let Some(items) = json.as_array() {
                let kinds: Vec<Option<bool>> = items.iter().map(|i| self.placeholder(i)).collect();
                if let Some(Some(literal)) = kinds.first().copied() {
                    if kinds.iter().all(|kind| *kind == Some(literal)) {
                        *json = Json::Array(self.values(literal));
                        return true;
                    }
                }
            }
        } else if let Some(literal) = self.placeholder(json) {
            *json = self.values(literal).remove(0);
            return true;
        }
        match json {
            Json::Array(items) => items.iter_mut().fold(false, |any, i| self.apply(i) | any),
            Json::Object(fields) => fields
                .values_mut()
                .fold(false, |any, f| self.apply(f) | any),
            _ => false,
        }
    }

    /// A placeholder still in `json`, as text.
    fn find(&self, json: &Json) -> Option<String> {
        if self.is_placeholder(json) {
            return Some(json.to_string());
        }
        if let Json::String(text) = json {
            if self.placeholder_texts.contains(text.as_str()) {
                return Some(json.to_string());
            }
        }
        match json {
            Json::Array(items) => items.iter().find_map(|i| self.find(i)),
            Json::Object(fields) => fields.values().find_map(|f| self.find(f)),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn utf8(text: &str) -> ScalarValue {
        ScalarValue::Utf8(text.into())
    }

    fn literal(value: &ScalarValue) -> Json {
        json!({ "Literal": serde_json::to_value(value).unwrap() })
    }

    fn column() -> Json {
        json!({"Column": {"name": "host"}})
    }

    fn slot(position: SlotPosition, placeholders: &[ScalarValue], values: &[&str]) -> SlotBinding {
        SlotBinding {
            position,
            placeholders: placeholders.to_vec(),
            values: values.iter().map(|v| v.to_string()).collect(),
        }
    }

    fn placeholders(n: usize) -> Vec<ScalarValue> {
        (0..n).map(|i| utf8(&format!("__sil_Y_{i}"))).collect()
    }

    /// `host IN (p0, p1, p2)` becomes `host IN ('a', 'b')`: the list takes
    /// the bound values, however many.
    #[test]
    fn in_list_takes_the_bound_values() {
        let p = placeholders(3);
        let mut expr = json!({"Filter": {"pred": {"InList": {
            "expr": column(),
            "list": p.iter().map(literal).collect::<Vec<_>>(),
            "negated": false,
        }}}});
        let changed = bind_json(&mut expr, &slot(SlotPosition::InList, &p, &["a", "b"])).unwrap();
        assert!(changed);
        assert_eq!(
            expr,
            json!({"Filter": {"pred": {"InList": {
                "expr": column(),
                "list": [literal(&utf8("a")), literal(&utf8("b"))],
                "negated": false,
            }}}})
        );
    }

    /// The rollup compensation form `host = p0 OR host = p1` becomes
    /// `host IN ('a', 'b', 'c')`.
    #[test]
    fn disjunction_of_equalities_becomes_an_in_list() {
        let p = placeholders(2);
        let eq = |value: &ScalarValue| {
            json!({"Compare": {"left": column(), "op": "Eq", "right": literal(value),
                "semantics": "Sql"}})
        };
        let mut expr = json!({"BoolAnd": [
            {"BoolOr": p.iter().map(eq).collect::<Vec<_>>()},
            {"Literal": {"Boolean": true}},
        ]});
        bind_json(&mut expr, &slot(SlotPosition::InList, &p, &["a", "b", "c"])).unwrap();
        assert_eq!(
            expr,
            json!({"BoolAnd": [
                {"InList": {
                    "expr": column(),
                    "list": [literal(&utf8("a")), literal(&utf8("b")), literal(&utf8("c"))],
                    "negated": false,
                }},
                {"Literal": {"Boolean": true}},
            ]})
        );
    }

    /// A selection property's list of placeholder values (not wrapped as
    /// literals) takes the bound values too.
    #[test]
    fn bare_value_lists_take_the_bound_values() {
        let p = placeholders(2);
        let mut selection =
            json!({"In": p.iter().map(|v| serde_json::to_value(v).unwrap()).collect::<Vec<_>>()});
        bind_json(&mut selection, &slot(SlotPosition::InList, &p, &["z"])).unwrap();
        assert_eq!(
            selection,
            json!({"In": [serde_json::to_value(utf8("z")).unwrap()]})
        );
    }

    /// A comparison hole takes its one value, converted to the
    /// placeholder's type; two values are an error.
    #[test]
    fn comparison_takes_exactly_one_value() {
        let p = vec![ScalarValue::Float64(1.5e300)];
        let mut expr = json!({"Compare": {"left": {"Column": {"name": "value"}}, "op": "Gt",
            "right": literal(&p[0]), "semantics": "Sql"}});
        let mut two = expr.clone();
        bind_json(&mut expr, &slot(SlotPosition::Comparison, &p, &["42.5"])).unwrap();
        assert_eq!(
            expr["Compare"]["right"],
            literal(&ScalarValue::Float64(42.5))
        );
        let error =
            bind_json(&mut two, &slot(SlotPosition::Comparison, &p, &["1", "2"])).unwrap_err();
        assert!(error.contains("one value"), "{error}");
    }

    /// A bound value that is not of the placeholder's type is an error.
    #[test]
    fn values_convert_to_the_placeholder_type() {
        let p = vec![
            ScalarValue::Int64(-7_000_000_001),
            ScalarValue::Int64(-7_000_000_002),
        ];
        let mut expr = json!({"InList": {"expr": column(),
            "list": p.iter().map(literal).collect::<Vec<_>>(), "negated": false}});
        let mut bad = expr.clone();
        bind_json(&mut expr, &slot(SlotPosition::InList, &p, &["3", "12"])).unwrap();
        assert_eq!(
            expr["InList"]["list"],
            json!([
                literal(&ScalarValue::Int64(12)),
                literal(&ScalarValue::Int64(3))
            ])
        );
        let error = bind_json(&mut bad, &slot(SlotPosition::InList, &p, &["x"])).unwrap_err();
        assert!(error.contains("\"x\""), "{error}");
    }

    /// A placeholder in a form the rewrite does not know (here an IN-list
    /// mixing a placeholder with another value) is an error, not a query
    /// silently filtering on the placeholder.
    #[test]
    fn a_leftover_placeholder_is_an_error() {
        let p = placeholders(2);
        let mut expr = json!({"InList": {"expr": column(),
            "list": [literal(&p[0]), literal(&utf8("other"))], "negated": false}});
        let error = bind_json(&mut expr, &slot(SlotPosition::InList, &p, &["a"])).unwrap_err();
        assert!(error.contains("__sil_Y_0"), "{error}");
    }

    /// Binding one slot of a plan that holds many large IN-list holes (an
    /// intent with a dozen dependent queries, 2000 planned values each)
    /// costs time linear in the plan's size, not in the plan's size times
    /// the slot's placeholder count: each value is looked up, not compared
    /// with every placeholder. (At the x10 scale a quadratic binding took
    /// ~30 s per bound query.)
    #[test]
    fn binding_a_large_plan_is_linear_in_its_size() {
        let holes = 30;
        let planned = 2000;
        let slots: Vec<Vec<ScalarValue>> = (0..holes)
            .map(|h| {
                (0..planned)
                    .map(|i| utf8(&format!("__sil_Y{h}_{i}")))
                    .collect()
            })
            .collect();
        let eq = |value: &ScalarValue| {
            json!({"Compare": {"left": column(), "op": "Eq", "right": literal(value),
                "semantics": "Sql"}})
        };
        let nodes: Vec<Json> = slots
            .iter()
            .enumerate()
            .map(|(h, p)| match h % 2 {
                0 => json!({"id": h, "Filter": {"pred": {"BoolOr": p.iter().map(eq).collect::<Vec<_>>()}}}),
                _ => json!({"id": h, "Scan": {"predicates": [{"InList": {"expr": column(),
                    "list": p.iter().map(literal).collect::<Vec<_>>(), "negated": false}}]}}),
            })
            .collect();
        let mut dag = json!({ "nodes": nodes });
        let values: Vec<String> = (0..1500).map(|i| format!("svc{i}")).collect();
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        let started = std::time::Instant::now();
        assert!(bind_json(&mut dag, &slot(SlotPosition::InList, &slots[0], &values)).unwrap());
        assert!(bind_json(&mut dag, &slot(SlotPosition::InList, &slots[1], &values)).unwrap());
        let elapsed = started.elapsed();
        assert_eq!(
            dag["nodes"][0]["Filter"]["pred"]["InList"]["list"]
                .as_array()
                .unwrap()
                .len(),
            1500
        );
        assert_eq!(
            dag["nodes"][1]["Scan"]["predicates"][0]["InList"]["list"]
                .as_array()
                .unwrap()
                .len(),
            1500
        );
        // The other holes keep their placeholders.
        assert_eq!(
            dag["nodes"][2]["Filter"]["pred"],
            json!({"BoolOr": slots[2].iter().map(eq).collect::<Vec<_>>()})
        );
        assert!(
            elapsed < std::time::Duration::from_secs(3),
            "binding took {elapsed:?}"
        );
    }

    /// [`bind`] over a plan of many nodes prepares each slot once, not
    /// once per node: 400 nodes and one 5000-placeholder hole bind in well
    /// under the budget (preparing the slot per node took ~2.4 s per bound
    /// query on the x10 plan).
    #[test]
    fn binding_a_plan_of_many_nodes_prepares_each_slot_once() {
        let p: Vec<ScalarValue> = (0..5000).map(|i| utf8(&format!("__sil_Y_{i}"))).collect();
        let mut nodes: Vec<Json> = (0..400)
            .map(|id| json!({"id": id, "payload": {"Project": {"cols": [{"Column": id}]}}}))
            .collect();
        nodes.push(
            json!({"id": 400, "payload": {"Filter": {"pred": {"InList": {"expr": column(),
            "list": p.iter().map(literal).collect::<Vec<_>>(), "negated": false}}}}}),
        );
        let dag = json!({"nodes": nodes, "edges": [], "roots": [400], "scalar_roots": []});
        let started = std::time::Instant::now();
        let mut changed = BTreeSet::new();
        let slot = slot(SlotPosition::InList, &p, &["a", "b"]);
        let prepared = PreparedSlot::new(&slot).unwrap();
        let mut bound = dag.clone();
        for node in bound["nodes"].as_array_mut().unwrap() {
            if prepared.rewrite(node).unwrap() {
                changed.insert(node["id"].as_u64().unwrap());
            }
        }
        let elapsed = started.elapsed();
        assert_eq!(changed, BTreeSet::from([400]));
        assert_eq!(
            bound["nodes"][400]["payload"]["Filter"]["pred"]["InList"]["list"],
            json!([literal(&utf8("a")), literal(&utf8("b"))])
        );
        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "binding took {elapsed:?}"
        );
    }

    /// An expression without the slot's placeholders is left as it is.
    #[test]
    fn other_expressions_are_unchanged() {
        let p = placeholders(1);
        let mut expr = json!({"InList": {"expr": column(),
            "list": [literal(&utf8("a"))], "negated": false}});
        let before = expr.clone();
        assert!(!bind_json(&mut expr, &slot(SlotPosition::InList, &p, &["b"])).unwrap());
        assert_eq!(expr, before);
    }
}
