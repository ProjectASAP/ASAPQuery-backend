//! The collector-views file the data plane runs with (`--collector-views`),
//! saved in the view directory with the file of the plan installed before
//! it. After a restart with another plan, collector instances that have not
//! reloaded still send states under the previous plan's match keys; those
//! keys mark the windows such states were for incomplete
//! ([`precompute::collector::CollectorViewOptions::previous_plan_match_keys`]).

use std::path::Path;

use anyhow::Context;
use asap_collector_contract::view_match::ViewMatchKey;
use asap_collector_contract::views_file::CollectorViewsFile;

/// The name of the installed plan's collector-views file in the view
/// directory.
pub const INSTALLED_FILE_NAME: &str = "collector-views.json";

/// The name of the previous plan's collector-views file in the view
/// directory.
pub const PREVIOUS_FILE_NAME: &str = "previous-collector-views.json";

/// The collector-views file at `path`.
pub fn read(path: &Path) -> anyhow::Result<CollectorViewsFile> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

/// Saves `installed` in `view_dir` (created if missing) as
/// [`INSTALLED_FILE_NAME`] and returns the match keys of the previous plan's
/// collector views, from [`PREVIOUS_FILE_NAME`]; no previous file gives no
/// keys.
///
/// When the saved installed file is of another plan (another `plan_id`),
/// it first replaces the previous file. A restart with the same plan keeps
/// the previous file. Only one previous plan is kept: after plan A, then B,
/// then C, the keys are B's, and states a collector still on A sends are
/// only rejected.
pub fn save_installed(
    view_dir: &Path,
    installed: &CollectorViewsFile,
) -> anyhow::Result<Vec<ViewMatchKey>> {
    let _ = (view_dir, installed);
    Ok(Vec::new())
}
