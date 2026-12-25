// SPDX-License-Identifier: Apache-2.0

use std::path::Path;

use quint_connect::runner::{Config as QuintConfig, RunConfig, TestConfig};

/// Derives a deterministic ITF cache manifest entry ID from a `quint-connect` runner config.
pub trait CacheKeyConfig {
  /// Returns the manifest entry identifier corresponding to this runner configuration.
  fn cache_entry_id(&self) -> String;
}

impl CacheKeyConfig for QuintConfig<RunConfig> {
  fn cache_entry_id(&self) -> String {
    let spec_path = Path::new(&self.gen_config.spec);
    let stem = spec_path.file_stem().and_then(|s| s.to_str()).unwrap_or("spec");
    if is_temp_spec_path(spec_path) {
      return format!("{stem}/{}", sanitize_cache_key(&self.test_name));
    }
    let init = self.gen_config.init.as_deref().filter(|s| !s.is_empty());
    let step = self.gen_config.step.as_deref().filter(|s| !s.is_empty());
    let main = self.gen_config.main.as_deref().filter(|s| !s.is_empty());
    let base_stem = stem
      .strip_suffix("_contract")
      .or_else(|| stem.strip_suffix("_boundary"))
      .or_else(|| stem.strip_suffix("_impl"))
      .unwrap_or(stem);
    match (init, step, main) {
      | (Some(i), Some(s), _) if i != "init" && s != "step" => {
        format!("{stem}/{}__{}", sanitize_cache_key(i), sanitize_cache_key(s))
      },
      | (Some(i), _, _) if i != "init" => format!("{stem}/{}", sanitize_cache_key(i)),
      | (_, Some(s), _) if s != "step" => format!("{stem}/{}", sanitize_cache_key(s)),
      | (_, _, Some(m)) if m != stem && m != base_stem => format!("{stem}/{}", sanitize_cache_key(m)),
      | _ => format!("{stem}/init"),
    }
  }
}

impl CacheKeyConfig for QuintConfig<TestConfig> {
  fn cache_entry_id(&self) -> String {
    let spec_path = Path::new(&self.gen_config.spec);
    let stem = spec_path.file_stem().and_then(|s| s.to_str()).unwrap_or("spec");
    if is_temp_spec_path(spec_path) {
      return format!("{stem}/{}", sanitize_cache_key(&self.test_name));
    }
    format!("{stem}/{}", sanitize_cache_key(&self.gen_config.test))
  }
}

fn is_temp_spec_path(spec_path: &Path) -> bool {
  spec_path.is_absolute() && !spec_path.components().any(|component| component.as_os_str() == "specs")
}

fn sanitize_cache_key(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut prev_sep = false;
  for ch in raw.chars() {
    if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
      out.push(ch);
      prev_sep = false;
    } else if !prev_sep && !out.is_empty() {
      out.push('_');
      prev_sep = true;
    }
  }
  while out.ends_with('_') {
    out.pop();
  }
  if out.is_empty() {
    String::from("default")
  } else {
    out
  }
}
