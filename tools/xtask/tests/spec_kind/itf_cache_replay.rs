// SPDX-License-Identifier: Apache-2.0
//! Hash-verified in-process `FRAKTOR_MBT_MODE=cache` ITF replayer for `spec_layout_mbt.rs` and
//! `qnt_spec_lint_version_mbt.rs` (self-contained within `tools/xtask` so `pr_readiness` trusted tar-extract stays intact, #2846).

use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  thread,
};

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

const MODE_ENV: &str = "FRAKTOR_MBT_MODE";
const EVIDENCE_ENV: &str = "FRAKTOR_MBT_TRACE_EVIDENCE";
const TEST_NAME_ENV: &str = "FRAKTOR_MBT_TEST_NAME";
const BUNDLE_FORMAT_V1: &str = "fraktor-itf-bundle-v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayMode {
  Live,
  Cache,
}

impl ReplayMode {
  pub fn from_env() -> Result<Self, String> {
    match env::var(MODE_ENV) {
      | Err(env::VarError::NotPresent) => Ok(Self::Live),
      | Err(env::VarError::NotUnicode(_)) => Err(format!("{MODE_ENV} is not valid UTF-8")),
      | Ok(raw) => match raw.trim() {
        | "" | "live" => Ok(Self::Live),
        | "cache" => Ok(Self::Cache),
        | other => Err(format!("unsupported {MODE_ENV}=`{other}` (expected `live` or `cache`)")),
      },
    }
  }
}

pub fn json_str(obj: &Map<String, Value>, key: &str) -> Result<String, String> {
  obj.get(key).and_then(Value::as_str).map(ToOwned::to_owned).ok_or_else(|| format!("missing string field `{key}`"))
}

pub fn json_bool(obj: &Map<String, Value>, key: &str) -> Result<bool, String> {
  obj.get(key).and_then(Value::as_bool).ok_or_else(|| format!("missing bool field `{key}`"))
}

pub fn json_u32(obj: &Map<String, Value>, key: &str) -> Result<u32, String> {
  let val = obj.get(key).ok_or_else(|| format!("missing int field `{key}`"))?;
  if let Some(n) = val.as_u64() {
    return u32::try_from(n).map_err(|_| format!("u32 overflow for `{key}`: {n}"));
  }
  if let Some(s) = val.get("#bigint").and_then(Value::as_str) {
    return s.parse::<u32>().map_err(|e| format!("invalid #bigint for `{key}`: {e}"));
  }
  Err(format!("invalid integer field `{key}`: {val}"))
}

pub fn replay_cached_entry<S, F>(manifest_dir: &Path, entry_id: &str, mut apply_step: F) -> Result<(), String>
where
  S: DeserializeOwned + PartialEq + std::fmt::Debug,
  F: FnMut(&str, &Map<String, Value>) -> Result<S, String>, {
  let repo_root = manifest_dir
    .parent()
    .and_then(Path::parent)
    .ok_or_else(|| format!("cannot resolve repo root from {}", manifest_dir.display()))?;
  let (stem, _) = entry_id.split_once('/').ok_or_else(|| format!("entry `{entry_id}` has no spec stem"))?;
  let manifest_rel = format!("{}/{stem}.json", itf_cache_domain::DEFAULT_MANIFEST_DIR_REL);
  let manifest_raw =
    fs::read_to_string(repo_root.join(&manifest_rel)).map_err(|e| format!("read {manifest_rel}: {e}"))?;
  let manifest: Value = serde_json::from_str(&manifest_raw).map_err(|e| format!("parse {manifest_rel}: {e}"))?;
  let entry = manifest
    .get("entries")
    .and_then(|e| e.get(entry_id))
    .ok_or_else(|| format!("missing entry `{entry_id}` in {manifest_rel}"))?;
  let spec_rel = entry.get("spec").and_then(Value::as_str).ok_or_else(|| "missing spec".to_owned())?;
  let trace_rel = entry.get("trace").and_then(Value::as_str).ok_or_else(|| "missing trace".to_owned())?;
  let want_qnt =
    entry.get("qnt_closure_hash").and_then(Value::as_str).ok_or_else(|| "missing qnt_closure_hash".to_owned())?;
  let want_itf =
    entry.get("itf_json_hash").and_then(Value::as_str).ok_or_else(|| "missing itf_json_hash".to_owned())?;

  let got_qnt = compute_closure_hash(repo_root, spec_rel)?;
  if got_qnt != want_qnt {
    return Err(format!("qnt_closure_hash mismatch for `{entry_id}`: expected {want_qnt}, got {got_qnt}"));
  }

  let trace_bytes = fs::read(repo_root.join(trace_rel)).map_err(|e| format!("read {trace_rel}: {e}"))?;
  let got_itf = sha256_hex(&trace_bytes);
  if got_itf != want_itf {
    return Err(format!("itf_json_hash mismatch for `{entry_id}`: expected {want_itf}, got {got_itf}"));
  }

  let payload: Value = serde_json::from_slice(&trace_bytes).map_err(|e| format!("parse {trace_rel}: {e}"))?;
  let traces: Vec<&Value> = if let Some(arr) = payload.get("traces").and_then(Value::as_array) {
    let fmt = payload.get("format").and_then(Value::as_str).unwrap_or("");
    if fmt != BUNDLE_FORMAT_V1 {
      return Err(format!("unexpected bundle format `{fmt}`"));
    }
    arr.iter().collect()
  } else {
    vec![&payload]
  };
  if traces.is_empty() {
    return Err(format!("cached ITF `{entry_id}` contains zero traces"));
  }

  let mut steps_executed = 0usize;
  let mut result = Ok(());
  'outer: for (trace_idx, trace) in traces.into_iter().enumerate() {
    let Some(states) = trace.get("states").and_then(Value::as_array) else {
      result = Err(format!("trace {} missing states array", trace_idx + 1));
      break;
    };
    if states.is_empty() {
      result = Err(format!("trace {} has zero states", trace_idx + 1));
      break;
    }
    for (step_idx, state) in states.iter().enumerate() {
      // A spec of `spec-version: 0.2.x` has `lastAction` and one record `state` (#3000).
      let (event, state) = match state.get("lastAction") {
        | Some(action) => (Some(action), state.get("state").unwrap_or(state)),
        | None => (state.get("event"), state),
      };
      let Some(event) = event else {
        result = Err(format!("step {step_idx} missing `event`"));
        break 'outer;
      };
      let Some(tag) = event.get("tag").and_then(Value::as_str) else {
        result = Err(format!("step {step_idx} missing `event.tag`"));
        break 'outer;
      };
      let empty = Map::new();
      let payload_obj = event.get("value").and_then(Value::as_object).unwrap_or(&empty);
      let driver_state = match apply_step(tag, payload_obj) {
        | Ok(s) => s,
        | Err(e) => {
          result = Err(format!("driver failed at step {step_idx}: {e}"));
          break 'outer;
        },
      };
      let normalized = normalize_itf_bigints(state);
      let spec_state: S = match serde_json::from_value(normalized) {
        | Ok(s) => s,
        | Err(e) => {
          result = Err(format!("deserialize spec state at step {step_idx}: {e}"));
          break 'outer;
        },
      };
      steps_executed += 1;
      if spec_state != driver_state {
        result = Err(format!(
          "cached ITF replay failed for `{entry_id}`: state invariant failed at step {step_idx} of trace {}:\nspec: \
           {spec_state:#?}\nimpl: {driver_state:#?}",
          trace_idx + 1
        ));
        break 'outer;
      }
    }
  }

  if steps_executed > 0 {
    if let Some(path) = env::var_os(EVIDENCE_ENV).filter(|v| !v.is_empty()).map(PathBuf::from) {
      record_evidence(&path, spec_rel, steps_executed)?;
    }
  }
  result
}

pub fn normalize_itf_bigints(val: &Value) -> Value {
  match val {
    | Value::Object(map) => {
      if map.len() == 1 {
        if let Some(raw) = map.get("#bigint").and_then(Value::as_str) {
          if let Ok(n) = raw.parse::<i64>() {
            return Value::from(n);
          }
          if let Ok(n) = raw.parse::<u64>() {
            return Value::from(n);
          }
        }
      }
      Value::Object(map.iter().map(|(k, v)| (k.clone(), normalize_itf_bigints(v))).collect())
    },
    | Value::Array(items) => Value::Array(items.iter().map(normalize_itf_bigints).collect()),
    | other => other.clone(),
  }
}

fn record_evidence(path: &Path, spec: &str, steps: usize) -> Result<(), String> {
  let test_name = env::var(TEST_NAME_ENV)
    .ok()
    .map(|s| s.trim().to_owned())
    .filter(|s| !s.is_empty())
    .or_else(|| thread::current().name().map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()));
  let mut rec = Map::new();
  rec.insert("spec".into(), Value::String(spec.replace('\\', "/")));
  if let Some(name) = test_name {
    rec.insert("test".into(), Value::String(name));
  }
  rec.insert("steps".into(), Value::from(steps));
  rec.insert("exit_code".into(), Value::from(0));
  rec.insert("mode".into(), Value::String("quint-connect".into()));
  let mut line = serde_json::to_string(&Value::Object(rec)).map_err(|e| e.to_string())?;
  line.push('\n');
  let mut file = OpenOptions::new().create(true).append(true).open(path).map_err(|e| e.to_string())?;
  file.write_all(line.as_bytes()).map_err(|e| e.to_string())
}

pub fn compute_closure_hash(repo_root: &Path, root_spec: &str) -> Result<String, String> {
  let mut files = BTreeMap::new();
  let mut visiting = BTreeSet::new();
  visit_qnt_closure(repo_root, root_spec, &mut visiting, &mut files)?;
  let mut buf = Vec::new();
  buf.extend_from_slice(itf_cache_domain::CLOSURE_DOMAIN_TAG);
  buf.extend_from_slice(&(files.len() as u64).to_be_bytes());
  for (path, bytes) in &files {
    buf.extend_from_slice(&(path.len() as u64).to_be_bytes());
    buf.extend_from_slice(path.as_bytes());
    buf.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    buf.extend_from_slice(bytes);
  }
  Ok(sha256_hex(&buf))
}

fn visit_qnt_closure(
  repo_root: &Path,
  rel_path: &str,
  visiting: &mut BTreeSet<String>,
  files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), String> {
  if files.contains_key(rel_path) {
    return Ok(());
  }
  if !visiting.insert(rel_path.to_owned()) {
    return Err(format!("cyclic `.qnt` import involving `{rel_path}`"));
  }
  let bytes = fs::read(repo_root.join(rel_path)).map_err(|e| format!("read {rel_path}: {e}"))?;
  let source = std::str::from_utf8(&bytes).map_err(|e| format!("utf8 {rel_path}: {e}"))?;
  for raw_line in source.lines() {
    let line = raw_line.split("//").next().unwrap_or("").trim();
    if !(line.starts_with("import ") || line.starts_with("export ")) {
      continue;
    }
    let Some((_, after_from)) = line.split_once(" from ") else {
      continue;
    };
    let trimmed = after_from.trim();
    let Some(rest) = trimmed.strip_prefix('"') else {
      continue;
    };
    let Some((target, _)) = rest.split_once('"') else {
      continue;
    };
    let Some(resolved) = resolve_import_path(rel_path, target) else {
      return Err(format!("invalid import target `{target}` in `{rel_path}`"));
    };
    visit_qnt_closure(repo_root, &resolved, visiting, files)?;
  }
  visiting.remove(rel_path);
  files.insert(rel_path.to_owned(), bytes);
  Ok(())
}

fn resolve_import_path(spec_path: &str, raw_target: &str) -> Option<String> {
  if raw_target.is_empty() || raw_target.starts_with('/') {
    return None;
  }
  let mut parts: Vec<&str> = match spec_path.rsplit_once('/') {
    | Some((parent, _)) => parent.split('/').filter(|part| !part.is_empty()).collect(),
    | None => Vec::new(),
  };
  let with_ext = format!("{raw_target}.qnt");
  for segment in with_ext.split('/') {
    match segment {
      | "" | "." => {},
      | ".." => {
        parts.pop()?;
      },
      | normal => parts.push(normal),
    }
  }
  (!parts.is_empty()).then(|| parts.join("/"))
}

pub fn sha256_hex(input: &[u8]) -> String {
  const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
    0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
    0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
    0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
    0xc67178f2,
  ];
  let mut h: [u32; 8] =
    [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
  let bit_len = (input.len() as u64) * 8;
  let mut msg = input.to_vec();
  msg.push(0x80);
  while msg.len() % 64 != 56 {
    msg.push(0);
  }
  msg.extend_from_slice(&bit_len.to_be_bytes());
  for chunk in msg.as_chunks::<64>().0 {
    let mut w = [0u32; 64];
    for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
      w[i] = u32::from_be_bytes(*word);
    }
    for i in 16..64 {
      let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
      let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
      w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
    for i in 0..64 {
      let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
      let ch = (e & f) ^ ((!e) & g);
      let temp1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
      let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
      let maj = (a & b) ^ (a & c) ^ (b & c);
      let temp2 = s0.wrapping_add(maj);
      hh = g;
      g = f;
      f = e;
      e = d.wrapping_add(temp1);
      d = c;
      c = b;
      b = a;
      a = temp1.wrapping_add(temp2);
    }
    for (slot, delta) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
      *slot = slot.wrapping_add(delta);
    }
  }
  let mut hex = String::with_capacity(64);
  for word in h {
    hex.push_str(&format!("{word:08x}"));
  }
  hex
}
