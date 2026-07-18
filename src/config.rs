use serde::{Deserialize, Serialize};
use std::{collections::HashMap, path::PathBuf};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Config {
    pub projects: HashMap<String, PathBuf>,
    /// Optional compiler/Rojo freshness contract. When configured, no test run is dispatched
    /// until every marker was produced after all of its source roots and Studio exposes the exact
    /// same bytes as a ModuleScript's Source.
    pub freshness: Option<FreshnessConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FreshnessConfig {
    #[serde(default = "default_freshness_timeout_seconds")]
    pub timeout_seconds: u64,
    #[serde(default)]
    pub markers: Vec<FreshnessMarkerConfig>,
    /// Optional exact script-tree contracts for the documented constrained Rojo 7.7
    /// default-legacy Lua/Luau/JSON subset. These close the ordering hole where a tiny generation
    /// marker can reach Studio before earlier, larger script updates.
    #[serde(default)]
    pub rojo_sources: Vec<RojoSourcesConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FreshnessMarkerConfig {
    /// File containing the exact Luau source expected in Studio. Relative to the project root.
    pub file: PathBuf,
    /// Studio path in `Service/Child/ModuleScript` form.
    pub instance: String,
    /// Required atomic compiler status JSON with generation and sourceDigest. Kept outside
    /// Rojo-mounted trees.
    pub status_file: Option<PathBuf>,
    /// Source trees whose newest mtime must not be newer than the marker.
    #[serde(default)]
    pub source_roots: Vec<PathBuf>,
    /// Compiler-relevant extensions (without dots) considered by the mtime scan.
    #[serde(default = "default_source_extensions")]
    pub source_extensions: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RojoSourcesConfig {
    /// Filesystem tree whose Lua/Luau/JSON files Rojo mounts. Relative to the project root.
    pub root: PathBuf,
    /// Studio path corresponding to `root`, in `Service/Child` form.
    pub studio_root: String,
    /// File suffixes to omit before applying Rojo's script mapping. Matching is case-sensitive
    /// and uses normalized `/` relative paths.
    #[serde(default)]
    pub excluded_suffixes: Vec<String>,
}

fn default_freshness_timeout_seconds() -> u64 {
    30
}

fn default_source_extensions() -> Vec<String> {
    ["ts", "tsx", "json", "lua", "luau"]
        .into_iter()
        .map(str::to_string)
        .collect()
}
