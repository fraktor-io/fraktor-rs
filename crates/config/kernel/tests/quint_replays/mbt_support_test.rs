// SPDX-License-Identifier: Apache-2.0

//! Zero-dependency dual-mode (`live` / `cache`) Quint ITF trace loader for `fraktor-config-kernel`
//! MBT tests (#1013).

use std::{
  collections::BTreeMap,
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process::Command,
};

use fraktor_config_kernel::value::ConfigValue;

const SEED: &str = "0x2879";

/// The main module of a Quint spec and the length of its traces.
pub(crate) struct QuintModel {
  pub(crate) main: &'static str,
  pub(crate) max_steps: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MbtMode {
  Live,
  Cache,
}

impl MbtMode {
  fn from_env() -> Self {
    match env::var("FRAKTOR_MBT_MODE") {
      | Ok(v) if v.trim().eq_ignore_ascii_case("cache") => Self::Cache,
      | Ok(v) if v.trim().is_empty() || v.trim().eq_ignore_ascii_case("live") => Self::Live,
      | Err(_) => Self::Live,
      | Ok(other) => panic!("invalid FRAKTOR_MBT_MODE `{other}` (expected `live` or `cache`)"),
    }
  }
}

/// Loads dual-mode (`live` / `cache`) Quint ITF traces for `spec` starting at `init` and
/// passes them to `replay`. `spec` is the path below the crate directory, and its file stem names the
/// directory of the cached traces.
pub(crate) fn run_mbt<R>(
  spec: &str,
  model: &QuintModel,
  init: &str,
  samples: usize,
  test_name: &str,
  replay: impl FnOnce(&[ConfigValue]) -> R,
) -> R {
  let traces = load_traces(spec, model, init, samples, test_name);
  replay(&traces)
}

pub(crate) fn extract_states(trace: &ConfigValue) -> &[ConfigValue] {
  let ConfigValue::Object(obj) = trace else {
    panic!("expected trace object");
  };
  let Some(ConfigValue::List(states, _)) = obj.get("states") else {
    panic!("expected `states` list in ITF trace");
  };
  states
}

pub(crate) fn field_str<'a>(obj: &'a ConfigValue, key: &str) -> &'a str {
  let ConfigValue::Object(map) = obj else {
    panic!("expected object state");
  };
  match map.get(key) {
    | Some(ConfigValue::String(s, _)) => s.as_str(),
    | other => panic!("expected string field `{key}`, got {other:?}"),
  }
}

pub(crate) fn field_bigint(obj: &ConfigValue, key: &str) -> u64 {
  let ConfigValue::Object(map) = obj else {
    panic!("expected object state");
  };
  match map.get(key) {
    | Some(ConfigValue::Object(inner)) => match inner.get("#bigint") {
      | Some(ConfigValue::String(s, _)) => s.parse::<u64>().expect("parse #bigint"),
      | other => panic!("expected `#bigint` string in `{key}`, got {other:?}"),
    },
    | Some(ConfigValue::Int(n, _)) => u64::try_from(*n).expect("non-negative int"),
    | other => panic!("expected integer field `{key}`, got {other:?}"),
  }
}

pub(crate) fn field<'a>(obj: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(map) = obj else {
    panic!("expected object with `{key}`");
  };
  map.get(key).unwrap_or_else(|| panic!("missing field `{key}`"))
}

pub(crate) fn field_bool(obj: &ConfigValue, key: &str) -> bool {
  match field(obj, key) {
    | ConfigValue::Bool(value, _) => *value,
    | other => panic!("expected boolean field `{key}`, got {other:?}"),
  }
}

pub(crate) fn field_list<'a>(obj: &'a ConfigValue, key: &str) -> &'a [ConfigValue] {
  match field(obj, key) {
    | ConfigValue::List(items, _) => items,
    | other => panic!("expected list field `{key}`, got {other:?}"),
  }
}

/// Returns the entries of a Quint map with string keys.
pub(crate) fn field_map<'a>(obj: &'a ConfigValue, key: &str) -> BTreeMap<&'a str, &'a ConfigValue> {
  let entry = |pair: &'a ConfigValue| match pair {
    | ConfigValue::List(kv, _) => match kv.as_slice() {
      | [ConfigValue::String(name, _), value] => (name.as_str(), value),
      | other => panic!("expected a pair with a string key in `{key}`, got {other:?}"),
    },
    | other => panic!("expected a pair in `{key}`, got {other:?}"),
  };
  field_list(field(obj, key), "#map").iter().map(entry).collect()
}

/// Reads a Quint integer.
pub(crate) fn integer(value: &ConfigValue) -> i64 {
  match value {
    | ConfigValue::Int(n, _) => *n,
    | other => match field(other, "#bigint") {
      | ConfigValue::String(digits, _) => digits.parse().expect("parse #bigint"),
      | digits => panic!("expected `#bigint` string, got {digits:?}"),
    },
  }
}

pub(crate) fn field_str_map(obj: &ConfigValue, key: &str) -> BTreeMap<String, String> {
  let ConfigValue::Object(map) = obj else {
    panic!("expected object state");
  };
  let Some(ConfigValue::Object(inner)) = map.get(key) else {
    panic!("expected #map object for `{key}`");
  };
  let Some(ConfigValue::List(pairs, _)) = inner.get("#map") else {
    panic!("expected `#map` list in `{key}`");
  };
  let mut out = BTreeMap::new();
  for pair in pairs {
    let ConfigValue::List(kv, _) = pair else {
      panic!("expected 2-element pair in `#map`");
    };
    let (ConfigValue::String(k, _), ConfigValue::String(v, _)) = (&kv[0], &kv[1]) else {
      panic!("expected string pair in `#map`");
    };
    out.insert(k.clone(), v.clone());
  }
  out
}

fn repo_root() -> PathBuf {
  if let Ok(root) = env::var("FRAKTOR_REPO_ROOT") {
    if !root.trim().is_empty() {
      return PathBuf::from(root);
    }
  }
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .parent()
    .and_then(Path::parent)
    .and_then(Path::parent)
    .expect("workspace root")
    .to_path_buf()
}

fn spec_repo_rel(spec_crate_rel: &str) -> String {
  format!("crates/config/kernel/{spec_crate_rel}")
}

fn record_cache_evidence(spec_rel: &str, test_name: &str, steps: usize) {
  let Ok(path) = env::var("FRAKTOR_MBT_TRACE_EVIDENCE") else {
    return;
  };
  if path.trim().is_empty() || steps == 0 {
    return;
  }
  let name =
    env::var("FRAKTOR_MBT_TEST_NAME").ok().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| test_name.to_owned());
  let line = format!(
    "{{\"spec\":\"{spec_rel}\",\"test\":\"{name}\",\"steps\":{steps},\"exit_code\":0,\"mode\":\"quint-connect\"}}\n"
  );
  let mut file = OpenOptions::new().create(true).append(true).open(&path).expect("open evidence file");
  file.write_all(line.as_bytes()).expect("write evidence line");
}

fn load_traces(spec: &str, model: &QuintModel, init: &str, samples: usize, test_name: &str) -> Vec<ConfigValue> {
  let root = repo_root();
  let spec_rel = spec_repo_rel(spec);
  match MbtMode::from_env() {
    | MbtMode::Cache => {
      let stem = Path::new(spec).file_stem().and_then(|stem| stem.to_str()).expect("spec file stem");
      let cache_path = root.join(format!("itf-cache/traces/{stem}/{init}.itf.json"));
      let raw = fs::read_to_string(&cache_path)
        .unwrap_or_else(|e| panic!("read cached ITF trace {}: {e}", cache_path.display()));
      let parsed = ConfigValue::parse_str(&raw).expect("parse cached ITF JSON");
      let traces = extract_bundle_traces(parsed);
      let steps: usize = traces.iter().map(|t| extract_states(t).len()).sum();
      record_cache_evidence(&spec_rel, test_name, steps);
      traces
    },
    | MbtMode::Live => run_quint_live(&root, model, &spec_rel, init, samples),
  }
}

fn run_quint_live(root: &Path, model: &QuintModel, spec_rel: &str, init: &str, samples: usize) -> Vec<ConfigValue> {
  let tmp_dir = env::temp_dir().join(format!("fraktor-{}-mbt-{}-{init}", model.main, std::process::id()));
  if tmp_dir.exists() {
    fs::remove_dir_all(&tmp_dir).expect("clean temp dir");
  }
  fs::create_dir_all(&tmp_dir).expect("create temp dir");
  let out_pattern = tmp_dir.join("trace_{seq}.itf.json");
  let quint_bin = resolve_quint_bin(root);
  let output = Command::new(&quint_bin)
    .current_dir(root)
    .args([
      "run",
      "--mbt",
      &format!("--main={}", model.main),
      &format!("--init={init}"),
      "--step=step",
      &format!("--seed={SEED}"),
      &format!("--max-samples={samples}"),
      &format!("--max-steps={}", model.max_steps),
      &format!("--n-traces={samples}"),
      &format!("--out-itf={}", out_pattern.display()),
      spec_rel,
    ])
    .output()
    .unwrap_or_else(|e| panic!("spawn {}: {e}", quint_bin.display()));
  if !output.status.success() {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let _rm = fs::remove_dir_all(&tmp_dir);
    panic!("quint run failed (status {:?}):\nstdout:\n{stdout}\nstderr:\n{stderr}", output.status.code());
  }
  let mut paths: Vec<PathBuf> = fs::read_dir(&tmp_dir)
    .expect("read temp dir")
    .filter_map(|e| e.ok().map(|ent| ent.path()))
    .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("json"))
    .collect();
  paths.sort();
  let mut traces = Vec::with_capacity(paths.len());
  for path in &paths {
    let raw = fs::read_to_string(path).expect("read generated ITF trace");
    traces.push(ConfigValue::parse_str(&raw).expect("parse generated ITF JSON"));
  }
  fs::remove_dir_all(&tmp_dir).expect("remove temp dir");
  assert!(!traces.is_empty(), "quint run produced zero ITF traces for `{init}`");
  traces
}

fn resolve_quint_bin(root: &Path) -> PathBuf {
  let local = root.join("node_modules/.bin/quint");
  if local.exists() {
    local
  } else {
    PathBuf::from("quint")
  }
}

fn extract_bundle_traces(val: ConfigValue) -> Vec<ConfigValue> {
  let ConfigValue::Object(obj) = val else {
    panic!("expected JSON object at ITF root");
  };
  if let Some(ConfigValue::List(traces, _)) = obj.get("traces") {
    traces.clone()
  } else {
    vec![ConfigValue::Object(obj)]
  }
}
