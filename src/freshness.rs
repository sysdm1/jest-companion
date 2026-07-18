use crate::{
    config::{Config, FreshnessMarkerConfig, RojoSourcesConfig},
    rojo_json,
};
use anyhow::Context;
use fs_err::tokio as fs;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

/// Exact filesystem-to-Studio state the plugin must observe before it may start a run.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum FreshnessExpectation {
    Marker {
        instance: String,
        source: String,
    },
    RojoSources {
        #[serde(rename = "studioRoot")]
        studio_root: String,
        #[serde(rename = "scriptCount")]
        script_count: usize,
        #[serde(rename = "treeSha")]
        tree_sha: String,
    },
}

#[derive(Debug)]
pub struct NotReady {
    reason: String,
    compiler_error: bool,
}

impl std::fmt::Display for NotReady {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

impl NotReady {
    /// Whether retrying the same filesystem state cannot make it ready (for example a current
    /// compiler failure, malformed JSON input, or invalid freshness configuration).
    pub fn is_terminal(&self) -> bool {
        self.compiler_error
    }
}

#[derive(Deserialize)]
struct CompilerStatus {
    status: String,
    generation: Option<String>,
    #[serde(rename = "sourceDigest")]
    source_digest: Option<String>,
    #[serde(default)]
    diagnostics: String,
}

struct SourceFile {
    relative_path: String,
    contents: Vec<u8>,
    modified: SystemTime,
    absolute_path: PathBuf,
}

#[derive(Debug)]
struct SourceScan {
    digest: String,
    newest: Option<(SystemTime, PathBuf)>,
}

/// Wait until the compiler has published all configured markers. Marker deletion at the start of
/// a watch generation makes this naturally wait through an in-progress build; a failed build
/// stays not-ready instead of silently running the last successful Luau output.
pub async fn wait(
    config: &Config,
    project_root: &Path,
) -> anyhow::Result<Vec<FreshnessExpectation>> {
    let Some(freshness) = &config.freshness else {
        return Ok(Vec::new());
    };

    if freshness.markers.is_empty() && freshness.rojo_sources.is_empty() {
        anyhow::bail!(
            "[freshness] is configured but has no [[freshness.markers]] or [[freshness.rojo_sources]] entries"
        );
    }

    let timeout = Duration::from_secs(freshness.timeout_seconds);
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let last_reason = match snapshot(config, project_root).await {
            Ok(expectations) => return Ok(expectations),
            Err(not_ready) if not_ready.is_terminal() => {
                anyhow::bail!(not_ready.to_string())
            }
            Err(not_ready) => not_ready.to_string(),
        };

        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!(
                "Build output was not ready after {}s: {last_reason}. The compiler may still be \
                 running or may have failed; tests were not dispatched.",
                freshness.timeout_seconds
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Read a coherent ready snapshot once. This is called both before queueing a run and immediately
/// before dispatch, closing the edit-between-queue-and-poll race.
pub async fn snapshot(
    config: &Config,
    project_root: &Path,
) -> Result<Vec<FreshnessExpectation>, NotReady> {
    let Some(freshness) = &config.freshness else {
        return Ok(Vec::new());
    };

    let mut expectations =
        Vec::with_capacity(freshness.markers.len() + freshness.rojo_sources.len());
    for marker in &freshness.markers {
        if marker.status_file.is_none() {
            return Err(NotReady {
                reason: format!(
                    "freshness marker '{}' requires status_file with generation and sourceDigest",
                    marker.file.display()
                ),
                compiler_error: true,
            });
        }
        let source_scan = scan_sources(project_root, marker).await?;
        let status = read_compiler_status(project_root, marker)
            .await?
            .expect("status_file was validated above");

        if !matches!(status.status.as_str(), "building" | "success" | "error") {
            return Err(NotReady {
                reason: format!("compiler has invalid status value '{}'", status.status),
                compiler_error: true,
            });
        }
        if status.status == "building" {
            return Err(NotReady {
                reason: "compiler is building the next generation".to_string(),
                compiler_error: false,
            });
        }

        let Some(status_digest) = status.source_digest.as_deref() else {
            return Err(NotReady {
                reason: format!("compiler {} status is missing sourceDigest", status.status),
                compiler_error: true,
            });
        };
        if !status_digest.eq_ignore_ascii_case(&source_scan.digest) {
            return Err(NotReady {
                reason: format!(
                    "compiler {} status describes source digest {}, but current inputs are {}",
                    status.status, status_digest, source_scan.digest
                ),
                compiler_error: false,
            });
        }

        if status.status == "error" {
            let diagnostics = if status.diagnostics.trim().is_empty() {
                "(compiler reported an error without diagnostics)"
            } else {
                &status.diagnostics
            };
            return Err(NotReady {
                reason: format!("Compiler failed:\n{diagnostics}"),
                compiler_error: true,
            });
        }

        let marker_path = project_root.join(&marker.file);
        let marker_metadata = fs::metadata(&marker_path).await.map_err(|error| NotReady {
            reason: format!(
                "marker '{}' is missing or unreadable ({error})",
                marker_path.display()
            ),
            compiler_error: false,
        })?;
        if !marker_metadata.is_file() {
            return Err(NotReady {
                reason: format!("marker '{}' is not a file", marker_path.display()),
                compiler_error: false,
            });
        }

        let marker_mtime = marker_metadata.modified().map_err(|error| NotReady {
            reason: format!(
                "could not read marker timestamp '{}': {error}",
                marker_path.display()
            ),
            compiler_error: false,
        })?;

        if let Some((source_mtime, source_path)) = source_scan.newest
            && marker_mtime < source_mtime
        {
            return Err(NotReady {
                reason: format!(
                    "marker '{}' is older than source '{}'",
                    marker_path.display(),
                    source_path.display()
                ),
                compiler_error: false,
            });
        }

        let source = fs::read_to_string(&marker_path)
            .await
            .with_context(|| format!("failed to read marker '{}'", marker_path.display()))
            .map_err(|error| NotReady {
                reason: error.to_string(),
                compiler_error: false,
            })?;

        let Some(generation) = &status.generation else {
            return Err(NotReady {
                reason: "compiler success status is missing generation".to_string(),
                compiler_error: true,
            });
        };
        let expected_source = format!(
            "return {}\n",
            serde_json::to_string(generation).expect("strings always serialize")
        );
        if source != expected_source {
            return Err(NotReady {
                reason: format!(
                    "compiler marker generation does not match success status generation '{generation}'"
                ),
                compiler_error: false,
            });
        }

        expectations.push(FreshnessExpectation::Marker {
            instance: marker.instance.clone(),
            source,
        });
    }

    for rojo_sources in &freshness.rojo_sources {
        expectations.push(snapshot_rojo_sources(project_root, rojo_sources).await?);
    }

    Ok(expectations)
}

struct RojoScript {
    studio_path: String,
    class_name: &'static str,
    source: String,
}

async fn snapshot_rojo_sources(
    project_root: &Path,
    config: &RojoSourcesConfig,
) -> Result<FreshnessExpectation, NotReady> {
    if config.studio_root.is_empty() {
        return Err(NotReady {
            reason: "freshness Rojo source studio_root must not be empty".to_string(),
            compiler_error: true,
        });
    }
    let root = project_root.join(&config.root);
    let metadata = match fs::symlink_metadata(&root).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(NotReady {
                reason: format!("Rojo source root '{}' is missing", root.display()),
                compiler_error: false,
            });
        }
        Err(error) => {
            return Err(NotReady {
                reason: format!(
                    "Rojo source root '{}' is unreadable ({error})",
                    root.display()
                ),
                compiler_error: true,
            });
        }
    };
    if metadata.file_type().is_symlink() {
        return Err(NotReady {
            reason: format!(
                "Rojo source root '{}' must not be a symlink",
                root.display()
            ),
            compiler_error: true,
        });
    }

    let mut paths = Vec::new();
    if metadata.is_file() {
        paths.push((
            root.clone(),
            root.file_name().map(PathBuf::from).unwrap_or_default(),
            true,
        ));
    } else if metadata.is_dir() {
        let mut directories = vec![root.clone()];
        while let Some(directory) = directories.pop() {
            let mut entries = fs::read_dir(&directory).await.map_err(|error| NotReady {
                reason: format!(
                    "could not scan Rojo source directory '{}': {error}",
                    directory.display()
                ),
                compiler_error: true,
            })?;
            while let Some(entry) = entries.next_entry().await.map_err(|error| NotReady {
                reason: format!(
                    "could not scan Rojo source directory '{}': {error}",
                    directory.display()
                ),
                compiler_error: true,
            })? {
                let file_type = entry.file_type().await.map_err(|error| NotReady {
                    reason: format!(
                        "could not inspect Rojo source '{}': {error}",
                        entry.path().display()
                    ),
                    compiler_error: true,
                })?;
                if file_type.is_symlink() {
                    continue;
                }
                let path = entry.path();
                if file_type.is_dir() {
                    directories.push(path);
                } else if file_type.is_file() {
                    let relative = path.strip_prefix(&root).map_err(|error| NotReady {
                        reason: format!(
                            "could not make Rojo source '{}' relative to '{}': {error}",
                            path.display(),
                            root.display()
                        ),
                        compiler_error: true,
                    })?;
                    let relative = relative.to_path_buf();
                    paths.push((path, relative, false));
                }
            }
        }
    } else {
        return Err(NotReady {
            reason: format!(
                "Rojo source root '{}' is not a file or directory",
                root.display()
            ),
            compiler_error: true,
        });
    }

    let mut scripts = Vec::new();
    for (path, relative, is_root_file) in paths {
        let relative = relative.to_str().ok_or_else(|| NotReady {
            reason: format!(
                "Rojo source path '{}' is not valid UTF-8",
                relative.display()
            ),
            compiler_error: true,
        })?;
        let relative = relative.replace('\\', "/");
        if config
            .excluded_suffixes
            .iter()
            .any(|suffix| relative.ends_with(suffix))
        {
            continue;
        }
        if let Some(reason) = unsupported_rojo_source(&relative) {
            return Err(NotReady {
                reason: format!(
                    "Rojo source '{}' uses unsupported mapping ({reason}); exclude it or use a dedicated supported root",
                    path.display()
                ),
                compiler_error: true,
            });
        }
        let Some((mut studio_path, class_name, is_json)) = map_rojo_script(&relative) else {
            continue;
        };
        if is_root_file {
            studio_path.clear();
        }
        let raw_source = fs::read_to_string(&path).await.map_err(|error| NotReady {
            reason: format!("could not read Rojo source '{}': {error}", path.display()),
            compiler_error: true,
        })?;
        let source = if is_json {
            rojo_json::to_module_source(&raw_source).map_err(|error| NotReady {
                reason: format!(
                    "could not convert Rojo JSON source '{}': {error:#}",
                    path.display()
                ),
                compiler_error: true,
            })?
        } else {
            raw_source.replace("\r\n", "\n")
        };
        scripts.push(RojoScript {
            studio_path,
            class_name,
            source,
        });
    }

    scripts.sort_by(|left, right| {
        left.studio_path
            .as_bytes()
            .cmp(right.studio_path.as_bytes())
    });
    for pair in scripts.windows(2) {
        if pair[0].studio_path == pair[1].studio_path {
            return Err(NotReady {
                reason: format!(
                    "multiple Rojo source files map to Studio path '{}/{}'",
                    config.studio_root, pair[0].studio_path
                ),
                compiler_error: true,
            });
        }
    }

    let mut tree_hasher = Sha256::new();
    for script in &scripts {
        let path = script.studio_path.as_bytes();
        let source = script.source.as_bytes();
        tree_hasher
            .update(format!("{}:{}:{}\n", script.class_name, path.len(), source.len()).as_bytes());
        tree_hasher.update(path);
        tree_hasher.update(Sha256::digest(source));
    }

    Ok(FreshnessExpectation::RojoSources {
        studio_root: config.studio_root.clone(),
        script_count: scripts.len(),
        tree_sha: format!("{:x}", tree_hasher.finalize()),
    })
}

fn map_rojo_script(relative: &str) -> Option<(String, &'static str, bool)> {
    let lower = relative.to_ascii_lowercase();
    let (suffix, class_name, is_json) = if lower.ends_with(".server.luau") {
        (".server.luau", "Script", false)
    } else if lower.ends_with(".server.lua") {
        (".server.lua", "Script", false)
    } else if lower.ends_with(".client.luau") {
        (".client.luau", "LocalScript", false)
    } else if lower.ends_with(".client.lua") {
        (".client.lua", "LocalScript", false)
    } else if lower.ends_with(".luau") {
        (".luau", "ModuleScript", false)
    } else if lower.ends_with(".lua") {
        (".lua", "ModuleScript", false)
    } else if lower.ends_with(".json") {
        (".json", "ModuleScript", true)
    } else {
        return None;
    };
    let mut studio_path = relative[..relative.len() - suffix.len()].to_string();
    if !is_json && studio_path == "init" {
        studio_path.clear();
    } else if !is_json && let Some(parent) = studio_path.strip_suffix("/init") {
        studio_path = parent.to_string();
    }
    Some((studio_path, class_name, is_json))
}

fn unsupported_rojo_source(relative: &str) -> Option<&'static str> {
    let lower = relative.to_ascii_lowercase();
    if lower.ends_with(".plugin.lua") || lower.ends_with(".plugin.luau") {
        Some("plugin scripts are outside the default-legacy Lua/JSON subset")
    } else if lower.ends_with(".meta.json") {
        Some("metadata can change the mapped class or properties")
    } else if lower.ends_with(".model.json") || lower.ends_with(".project.json") {
        Some("model/project JSON is not a JSON ModuleScript")
    } else if lower.ends_with(".jsonc") {
        Some(".jsonc mapping is not supported; use .json or exclude it")
    } else if lower.ends_with(".toml")
        || lower.ends_with(".csv")
        || lower.ends_with(".yml")
        || lower.ends_with(".yaml")
        || lower.ends_with(".rbxm")
        || lower.ends_with(".rbxmx")
    {
        Some("this Rojo middleware can create scripts but is not supported")
    } else {
        None
    }
}

async fn read_compiler_status(
    project_root: &Path,
    marker: &FreshnessMarkerConfig,
) -> Result<Option<CompilerStatus>, NotReady> {
    let Some(status_file) = &marker.status_file else {
        return Ok(None);
    };
    let status_path = project_root.join(status_file);
    let contents = fs::read_to_string(&status_path)
        .await
        .map_err(|error| NotReady {
            reason: format!(
                "compiler status '{}' is missing or unreadable ({error})",
                status_path.display()
            ),
            compiler_error: false,
        })?;
    serde_json::from_str(&contents)
        .map(Some)
        .map_err(|error| NotReady {
            reason: format!(
                "compiler status '{}' is invalid JSON ({error})",
                status_path.display()
            ),
            compiler_error: true,
        })
}

async fn scan_sources(
    project_root: &Path,
    marker: &FreshnessMarkerConfig,
) -> Result<SourceScan, NotReady> {
    let mut hasher = Sha256::new();
    let mut newest: Option<(SystemTime, PathBuf)> = None;

    for (root_index, configured_root) in marker.source_roots.iter().enumerate() {
        let root = project_root.join(configured_root);
        let metadata = match fs::symlink_metadata(&root).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(NotReady {
                    reason: format!("source root '{}' is missing", root.display()),
                    compiler_error: false,
                });
            }
            Err(error) => {
                return Err(NotReady {
                    reason: format!("source root '{}' is unreadable ({error})", root.display()),
                    compiler_error: false,
                });
            }
        };
        if metadata.file_type().is_symlink() {
            return Err(NotReady {
                reason: format!("source root '{}' must not be a symlink", root.display()),
                compiler_error: true,
            });
        }

        let mut files = Vec::new();
        if metadata.is_file() {
            if has_extension(&root, &marker.source_extensions) {
                files.push(read_source_file(&root, "").await?);
            }
        } else if metadata.is_dir() {
            let mut directories = vec![root.clone()];
            while let Some(directory) = directories.pop() {
                let mut entries = fs::read_dir(&directory).await.map_err(|error| NotReady {
                    reason: format!(
                        "could not scan source directory '{}': {error}",
                        directory.display()
                    ),
                    compiler_error: false,
                })?;
                while let Some(entry) = entries.next_entry().await.map_err(|error| NotReady {
                    reason: format!(
                        "could not scan source directory '{}': {error}",
                        directory.display()
                    ),
                    compiler_error: false,
                })? {
                    let file_type = entry.file_type().await.map_err(|error| NotReady {
                        reason: format!(
                            "could not inspect source '{}': {error}",
                            entry.path().display()
                        ),
                        compiler_error: false,
                    })?;
                    if file_type.is_symlink() {
                        continue;
                    }
                    let path = entry.path();
                    if file_type.is_dir() {
                        directories.push(path);
                    } else if file_type.is_file() && has_extension(&path, &marker.source_extensions)
                    {
                        let relative = path.strip_prefix(&root).map_err(|error| NotReady {
                            reason: format!(
                                "could not make source '{}' relative to '{}': {error}",
                                path.display(),
                                root.display()
                            ),
                            compiler_error: false,
                        })?;
                        let relative = relative.to_str().ok_or_else(|| NotReady {
                            reason: format!(
                                "source path '{}' is not valid UTF-8",
                                relative.display()
                            ),
                            compiler_error: false,
                        })?;
                        let relative = relative.replace('\\', "/");
                        files.push(read_source_file(&path, &relative).await?);
                    }
                }
            }
        }

        files.sort_by(|left, right| {
            left.relative_path
                .as_bytes()
                .cmp(right.relative_path.as_bytes())
        });
        for file in files {
            update_newest(&file.absolute_path, Ok(file.modified), &mut newest)?;
            let path = file.relative_path.as_bytes();
            hasher.update(
                format!("{root_index}:{}:{}\n", path.len(), file.contents.len()).as_bytes(),
            );
            hasher.update(path);
            hasher.update(&file.contents);
        }
    }

    Ok(SourceScan {
        digest: format!("{:x}", hasher.finalize()),
        newest,
    })
}

async fn read_source_file(path: &Path, relative_path: &str) -> Result<SourceFile, NotReady> {
    let metadata = fs::metadata(path).await.map_err(|error| NotReady {
        reason: format!("could not inspect source '{}': {error}", path.display()),
        compiler_error: false,
    })?;
    let modified = metadata.modified().map_err(|error| NotReady {
        reason: format!(
            "could not read source timestamp '{}': {error}",
            path.display()
        ),
        compiler_error: false,
    })?;
    let contents = fs::read(path).await.map_err(|error| NotReady {
        reason: format!("could not read source '{}': {error}", path.display()),
        compiler_error: false,
    })?;
    Ok(SourceFile {
        relative_path: relative_path.to_string(),
        contents,
        modified,
        absolute_path: path.to_path_buf(),
    })
}

fn has_extension(path: &Path, source_extensions: &[String]) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            source_extensions.iter().any(|configured| {
                extension.eq_ignore_ascii_case(configured.trim_start_matches('.'))
            })
        })
}

fn update_newest(
    path: &Path,
    modified: std::io::Result<SystemTime>,
    newest: &mut Option<(SystemTime, PathBuf)>,
) -> Result<(), NotReady> {
    let modified = modified.map_err(|error| NotReady {
        reason: format!(
            "could not read source timestamp '{}': {error}",
            path.display()
        ),
        compiler_error: false,
    })?;
    if newest
        .as_ref()
        .is_none_or(|(newest_time, _)| modified > *newest_time)
    {
        *newest = Some((modified, path.to_path_buf()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{FreshnessConfig, FreshnessMarkerConfig};
    use std::{collections::HashMap, fs as std_fs};

    #[test]
    fn rojo_sources_serializes_the_exact_plugin_contract() {
        let expectation = FreshnessExpectation::RojoSources {
            studio_root: "ReplicatedStorage/tests".into(),
            script_count: 42,
            tree_sha: "abc123".into(),
        };

        assert_eq!(
            serde_json::to_string(&expectation).unwrap(),
            r#"{"studioRoot":"ReplicatedStorage/tests","scriptCount":42,"treeSha":"abc123"}"#
        );
    }

    fn config() -> Config {
        Config {
            projects: HashMap::new(),
            freshness: Some(FreshnessConfig {
                timeout_seconds: 1,
                markers: vec![FreshnessMarkerConfig {
                    file: "out/generation.luau".into(),
                    instance: "ReplicatedStorage/tests/generation".into(),
                    status_file: Some("status/compiler.json".into()),
                    source_roots: vec!["src".into()],
                    source_extensions: vec!["ts".into()],
                }],
                rojo_sources: Vec::new(),
            }),
        }
    }

    async fn write_success_status(config: &Config, root: &Path, generation: &str) {
        let marker = &config.freshness.as_ref().unwrap().markers[0];
        let digest = scan_sources(root, marker).await.unwrap().digest;
        let status_path = root.join(marker.status_file.as_ref().unwrap());
        std_fs::create_dir_all(status_path.parent().unwrap()).unwrap();
        std_fs::write(
            status_path,
            serde_json::json!({
                "status": "success",
                "generation": generation,
                "sourceDigest": digest,
                "diagnostics": "",
            })
            .to_string(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn returns_exact_marker_source_when_current() {
        let temp = tempfile::tempdir().unwrap();
        std_fs::create_dir_all(temp.path().join("src")).unwrap();
        std_fs::create_dir_all(temp.path().join("out")).unwrap();
        std_fs::write(temp.path().join("src/test.ts"), "export {}\n").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std_fs::write(
            temp.path().join("out/generation.luau"),
            "return \"process:1\"\n",
        )
        .unwrap();

        let config = config();
        write_success_status(&config, temp.path(), "process:1").await;
        let result = snapshot(&config, temp.path()).await.unwrap();
        assert_eq!(
            result,
            vec![FreshnessExpectation::Marker {
                instance: "ReplicatedStorage/tests/generation".into(),
                source: "return \"process:1\"\n".into(),
            }]
        );
    }

    #[tokio::test]
    async fn rejects_a_marker_older_than_source() {
        let temp = tempfile::tempdir().unwrap();
        std_fs::create_dir_all(temp.path().join("src")).unwrap();
        std_fs::create_dir_all(temp.path().join("out")).unwrap();
        std_fs::write(temp.path().join("out/generation.luau"), "return \"old\"\n").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std_fs::write(
            temp.path().join("src/test.ts"),
            "export const changed = true\n",
        )
        .unwrap();

        let config = config();
        write_success_status(&config, temp.path(), "old").await;
        let error = snapshot(&config, temp.path()).await.unwrap_err();
        assert!(error.to_string().contains("is older than source"));
    }

    #[tokio::test]
    async fn surfaces_compiler_diagnostics_immediately() {
        let temp = tempfile::tempdir().unwrap();
        std_fs::create_dir_all(temp.path().join("src")).unwrap();
        std_fs::create_dir_all(temp.path().join("status")).unwrap();
        std_fs::write(temp.path().join("src/test.ts"), "export {}\n").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        let config = config();
        let digest = scan_sources(temp.path(), &config.freshness.as_ref().unwrap().markers[0])
            .await
            .unwrap()
            .digest;
        std_fs::write(
            temp.path().join("status/compiler.json"),
            serde_json::json!({
                "status": "error",
                "generation": "watcher:7",
                "sourceDigest": digest,
                "diagnostics": "src/foo.ts(4,2): error TS2322: exact diagnostic\n  Type 'string' is not assignable",
            })
            .to_string(),
        )
        .unwrap();

        let error = wait(&config, temp.path()).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Compiler failed:\nsrc/foo.ts(4,2): error TS2322: exact diagnostic\n  Type 'string' is not assignable"
        );
    }

    #[tokio::test]
    async fn ignores_an_old_error_when_source_is_newer() {
        let temp = tempfile::tempdir().unwrap();
        std_fs::create_dir_all(temp.path().join("src")).unwrap();
        std_fs::create_dir_all(temp.path().join("status")).unwrap();
        std_fs::write(
            temp.path().join("status/compiler.json"),
            serde_json::json!({
                "status": "error",
                "generation": "watcher:old",
                "sourceDigest": "0000000000000000000000000000000000000000000000000000000000000000",
                "diagnostics": "stale diagnostic must not surface",
            })
            .to_string(),
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std_fs::write(
            temp.path().join("src/test.ts"),
            "export const fixed = true\n",
        )
        .unwrap();
        let config = config();

        let error = snapshot(&config, temp.path()).await.unwrap_err();
        assert!(!error.is_terminal());
        assert!(!error.to_string().contains("stale diagnostic"));
        assert!(error.to_string().contains("current inputs"));
    }

    #[tokio::test]
    async fn ignores_non_compiler_extensions_in_source_roots() {
        let temp = tempfile::tempdir().unwrap();
        std_fs::create_dir_all(temp.path().join("src")).unwrap();
        std_fs::create_dir_all(temp.path().join("out")).unwrap();
        std_fs::write(temp.path().join("src/test.ts"), "export {}\n").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std_fs::write(
            temp.path().join("out/generation.luau"),
            "return \"ready\"\n",
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std_fs::write(temp.path().join("src/description.md"), "new docs\n").unwrap();

        let config = config();
        write_success_status(&config, temp.path(), "ready").await;
        snapshot(&config, temp.path())
            .await
            .expect("markdown must not make compiler output stale");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn source_digest_matches_shared_v1_vector() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let source_root = temp.path().join("source-root");
        std_fs::create_dir_all(source_root.join("nested")).unwrap();
        std_fs::write(source_root.join("alpha.ts"), "export const alpha = 1;\n").unwrap();
        std_fs::write(source_root.join("nested/β.JSON"), "{\"snowman\":\"☃\"}\n").unwrap();
        std_fs::write(source_root.join("ignored.txt"), "ignored\n").unwrap();
        symlink(
            source_root.join("alpha.ts"),
            source_root.join("skipped-link.ts"),
        )
        .unwrap();
        std_fs::write(temp.path().join("root-file.LUAU"), "return \"root-file\"\n").unwrap();

        let marker = FreshnessMarkerConfig {
            file: "unused.luau".into(),
            instance: "ReplicatedStorage/unused".into(),
            status_file: None,
            source_roots: vec!["source-root".into(), "root-file.LUAU".into()],
            source_extensions: vec!["ts".into(), "json".into(), "luau".into()],
        };
        assert_eq!(
            scan_sources(temp.path(), &marker).await.unwrap().digest,
            "5ff33f6b4c0cc698fae41e4dbdc5bf8aa2b7a193dd28613ae13edbe3318d92cb"
        );
    }

    #[tokio::test]
    async fn root_file_maps_to_the_studio_root_itself() {
        let temp = tempfile::tempdir().unwrap();
        std_fs::write(temp.path().join("config.json"), "{\"enabled\":true}\n").unwrap();
        let config = RojoSourcesConfig {
            root: "config.json".into(),
            studio_root: "ReplicatedStorage/config".into(),
            excluded_suffixes: Vec::new(),
        };

        let expectation = snapshot_rojo_sources(temp.path(), &config).await.unwrap();
        let source = rojo_json::to_module_source("{\"enabled\":true}\n").unwrap();
        let mut expected = Sha256::new();
        expected.update(format!("ModuleScript:0:{}\n", source.len()));
        expected.update(Sha256::digest(source.as_bytes()));
        assert_eq!(
            expectation,
            FreshnessExpectation::RojoSources {
                studio_root: "ReplicatedStorage/config".into(),
                script_count: 1,
                tree_sha: format!("{:x}", expected.finalize()),
            }
        );
    }

    #[tokio::test]
    async fn rojo_tree_maps_script_classes_init_and_exclusions() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("out");
        std_fs::create_dir_all(root.join("feature")).unwrap();
        std_fs::write(root.join("plain.luau"), "return 1\r\n").unwrap();
        std_fs::write(root.join("feature/init.server.lua"), "print('server')\n").unwrap();
        std_fs::write(root.join("view.client.luau"), "print('client')\n").unwrap();
        std_fs::write(root.join("ignored.server.json"), "{\"ignored\":true}").unwrap();
        let config = RojoSourcesConfig {
            root: "out".into(),
            studio_root: "ReplicatedStorage/out".into(),
            excluded_suffixes: vec![".server.json".into()],
        };

        let expectation = snapshot_rojo_sources(temp.path(), &config).await.unwrap();
        assert!(matches!(
            expectation,
            FreshnessExpectation::RojoSources {
                script_count: 3,
                ..
            }
        ));
        assert_eq!(
            map_rojo_script("feature/init.server.lua").unwrap().0,
            "feature"
        );
        assert_eq!(
            map_rojo_script("view.client.luau").unwrap().1,
            "LocalScript"
        );
        assert_eq!(
            map_rojo_script("feature/init.json").unwrap().0,
            "feature/init",
            "Rojo only collapses Lua init scripts, not JSON modules"
        );
    }

    #[tokio::test]
    async fn missing_configured_source_root_is_not_ready() {
        let temp = tempfile::tempdir().unwrap();
        let marker = FreshnessMarkerConfig {
            file: "unused.luau".into(),
            instance: "ReplicatedStorage/unused".into(),
            status_file: None,
            source_roots: vec!["missing-source-root".into()],
            source_extensions: vec!["ts".into()],
        };
        let error = scan_sources(temp.path(), &marker).await.unwrap_err();
        assert!(!error.is_terminal());
        assert!(error.to_string().contains("source root"));
        assert!(error.to_string().contains("is missing"));
    }

    #[tokio::test]
    async fn marker_contract_requires_digest_status_file() {
        let temp = tempfile::tempdir().unwrap();
        let mut config = config();
        config.freshness.as_mut().unwrap().markers[0].status_file = None;
        let error = snapshot(&config, temp.path()).await.unwrap_err();
        assert!(error.is_terminal());
        assert!(error.to_string().contains("requires status_file"));
        assert!(error.to_string().contains("sourceDigest"));
    }

    #[tokio::test]
    async fn malformed_rojo_json_is_terminal_and_preserves_parse_detail() {
        let temp = tempfile::tempdir().unwrap();
        std_fs::write(temp.path().join("broken.json"), "{ nope: }").unwrap();
        let config = RojoSourcesConfig {
            root: "broken.json".into(),
            studio_root: "ReplicatedStorage/broken".into(),
            excluded_suffixes: Vec::new(),
        };
        let error = snapshot_rojo_sources(temp.path(), &config)
            .await
            .unwrap_err();
        assert!(error.is_terminal());
        assert!(error.to_string().contains("broken.json"));
        assert!(error.to_string().contains("on line 1 column"));
    }

    #[tokio::test]
    async fn unsupported_rojo_middleware_is_rejected_instead_of_silently_mismatched() {
        for file_name in [
            "tool.plugin.luau",
            "thing.meta.json",
            "thing.model.json",
            "nested.project.json",
            "data.jsonc",
            "data.toml",
            "package.rbxm",
        ] {
            let temp = tempfile::tempdir().unwrap();
            std_fs::write(temp.path().join(file_name), "{}").unwrap();
            let config = RojoSourcesConfig {
                root: ".".into(),
                studio_root: "ReplicatedStorage/root".into(),
                excluded_suffixes: Vec::new(),
            };
            let error = snapshot_rojo_sources(temp.path(), &config)
                .await
                .unwrap_err();
            assert!(error.is_terminal(), "{file_name} should be deterministic");
            assert!(error.to_string().contains(file_name));
            assert!(error.to_string().contains("unsupported mapping"));
        }
    }
}
