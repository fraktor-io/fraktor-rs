// SPDX-License-Identifier: Apache-2.0
//! Batched git blob reader and content-equivalence checker for `xtask spec-kind` layout ratchet
//! checks (#2833, #2851).

use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  fs,
  io::{BufRead, BufReader, Read, Write},
  path::{Path, PathBuf},
  process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use crate::{
  mbt_replay_policy::git_diff::git_cmd,
  qnt_imports::{lex_quint, parse_import_export, Token},
};

/// Batched read-only view of git blobs and modified crate paths at a base commit.
pub(super) struct BaseBlobs {
  root:           PathBuf,
  blobs:          HashMap<String, String>,
  touched_crates: BTreeSet<String>,
  content_cache:  HashMap<String, String>,
  batch_child:    Option<Child>,
  batch_stdin:    Option<ChildStdin>,
  batch_stdout:   Option<BufReader<ChildStdout>>,
}

impl BaseBlobs {
  pub(super) fn new(root: &Path, rev: &str) -> Result<Self, String> {
    let ls_tree = git_cmd(root, &["ls-tree", "-r", "-z", rev])?;
    if !ls_tree.status.success() {
      return Err(format!("git ls-tree {rev} failed: {}", String::from_utf8_lossy(&ls_tree.stderr).trim()));
    }
    let mut blobs = HashMap::new();
    for record in ls_tree.stdout.split(|&b| b == 0) {
      if record.is_empty() {
        continue;
      }
      let text = std::str::from_utf8(record).map_err(|_| "git ls-tree printed non-UTF-8 path".to_owned())?;
      let Some((meta, path)) = text.split_once('\t') else {
        continue;
      };
      let mut parts = meta.split_whitespace();
      let _mode = parts.next();
      if parts.next() == Some("blob") {
        if let Some(oid) = parts.next() {
          blobs.insert(path.to_owned(), oid.to_owned());
        }
      }
    }

    let mut touched_crates = BTreeSet::new();
    for args in [
      &["diff", "--name-only", "-z", "--no-renames", rev, "--", "crates"][..],
      &["ls-files", "-z", "--others", "--exclude-standard", "--", "crates"][..],
    ] {
      let output = git_cmd(root, args)?;
      if !output.status.success() {
        return Err(format!("git {}: {}", args.join(" "), String::from_utf8_lossy(&output.stderr).trim()));
      }
      let text = String::from_utf8_lossy(&output.stdout);
      for path in text.split('\0').filter(|p| !p.is_empty()) {
        touched_crates.insert(path.to_owned());
      }
    }

    Ok(Self {
      root: root.to_path_buf(),
      blobs,
      touched_crates,
      content_cache: HashMap::new(),
      batch_child: None,
      batch_stdin: None,
      batch_stdout: None,
    })
  }

  pub(super) fn has_path(&self, path: &str) -> bool {
    self.blobs.contains_key(path)
  }

  pub(super) fn is_touched_crate_path(&self, path: &str) -> bool {
    self.touched_crates.contains(path)
  }

  /// Collects real implementation leaf module stems under `<crate_dir>/src/**` at base without
  /// spawning additional git subprocesses.
  pub(super) fn bundle_impl_stems(&self, crate_dir: &str) -> BTreeSet<String> {
    let strip = format!("{crate_dir}/src/");
    let mut subdirs_by_parent: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut rs_by_parent: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for path in self.blobs.keys() {
      let Some(rel) = path.strip_prefix(&strip) else {
        continue;
      };
      let segs: Vec<&str> = rel.split('/').collect();
      for i in 0..segs.len().saturating_sub(1) {
        let parent = segs[..i].join("/");
        subdirs_by_parent.entry(parent).or_default().insert(segs[i].to_owned());
      }
      if let Some((last, prefix)) = segs.split_last() {
        if let Some(stem) = last.strip_suffix(".rs") {
          let parent = prefix.join("/");
          rs_by_parent.entry(parent).or_default().push(stem.to_owned());
        }
      }
    }
    let mut stems = BTreeSet::new();
    for (parent, rs_stems) in rs_by_parent {
      let subdirs = subdirs_by_parent.get(&parent);
      for stem in rs_stems {
        if matches!(stem.as_str(), "lib" | "mod" | "tests")
          || stem.ends_with("_test")
          || subdirs.is_some_and(|dirs| dirs.contains(&stem))
        {
          continue;
        }
        stems.insert(stem);
      }
    }
    stems
  }

  fn ensure_batch(&mut self) -> Result<(), String> {
    if self.batch_child.is_some() {
      return Ok(());
    }
    let mut child = Command::new("git")
      .arg("-C")
      .arg(&self.root)
      .args(["cat-file", "--batch"])
      .env_remove("GIT_DIR")
      .env_remove("GIT_WORK_TREE")
      .env_remove("GIT_INDEX_FILE")
      .stdin(Stdio::piped())
      .stdout(Stdio::piped())
      .stderr(Stdio::null())
      .spawn()
      .map_err(|err| format!("cannot spawn git cat-file --batch: {err}"))?;
    let stdin = child.stdin.take().ok_or_else(|| "git cat-file stdin unavailable".to_owned())?;
    let stdout = child.stdout.take().ok_or_else(|| "git cat-file stdout unavailable".to_owned())?;
    self.batch_stdin = Some(stdin);
    self.batch_stdout = Some(BufReader::new(stdout));
    self.batch_child = Some(child);
    Ok(())
  }

  pub(super) fn read_blob(&mut self, path: &str) -> Result<Option<String>, String> {
    let Some(oid) = self.blobs.get(path).cloned() else {
      return Ok(None);
    };
    if let Some(cached) = self.content_cache.get(&oid) {
      return Ok(Some(cached.clone()));
    }
    self.ensure_batch()?;
    let stdin = self.batch_stdin.as_mut().ok_or_else(|| "batch stdin missing".to_owned())?;
    writeln!(stdin, "{oid}").map_err(|err| format!("failed writing to git cat-file: {err}"))?;
    stdin.flush().map_err(|err| format!("failed flushing git cat-file: {err}"))?;

    let stdout = self.batch_stdout.as_mut().ok_or_else(|| "batch stdout missing".to_owned())?;
    let mut header = String::new();
    stdout.read_line(&mut header).map_err(|err| format!("failed reading git cat-file header: {err}"))?;
    let parts: Vec<&str> = header.split_whitespace().collect();
    if parts.len() < 3 || parts[1] != "blob" {
      return Err(format!("unexpected git cat-file header for {oid}: {}", header.trim()));
    }
    let size: usize = parts[2].parse().map_err(|err| format!("invalid blob size in git cat-file header: {err}"))?;
    let mut buf = vec![0u8; size];
    stdout.read_exact(&mut buf).map_err(|err| format!("failed reading git blob {oid}: {err}"))?;
    let mut nl = [0u8; 1];
    stdout.read_exact(&mut nl).map_err(|err| format!("failed reading trailing newline for {oid}: {err}"))?;
    let text = String::from_utf8(buf).map_err(|_| format!("git blob {oid} ({path}) is not valid UTF-8"))?;
    self.content_cache.insert(oid, text.clone());
    Ok(Some(text))
  }
}

impl Drop for BaseBlobs {
  fn drop(&mut self) {
    self.batch_stdin.take();
    self.batch_stdout.take();
    if let Some(mut child) = self.batch_child.take() {
      drop(child.wait());
    }
  }
}

struct CanonicalQnt {
  tokens:  String,
  imports: Vec<String>,
}

fn canonicalize_qnt(spec_path: &str, source: &str) -> Option<CanonicalQnt> {
  let tokens = lex_quint(source)?;
  let mut import_slots: HashMap<usize, usize> = HashMap::new();
  let mut imports = Vec::new();
  let mut idx = 0;

  while idx < tokens.len() {
    match &tokens[idx] {
      | Token::Ident(kw) if kw == "import" || kw == "export" => {
        let (next_idx, found) = parse_import_export(spec_path, &tokens, idx)?;
        if let Some((tok_idx, resolved)) = found {
          let slot = imports.len();
          imports.push(resolved);
          import_slots.insert(tok_idx, slot);
        }
        idx = next_idx;
      },
      | Token::Ident(kw) if kw == "from" => {
        if matches!(tokens.get(idx + 1), Some(Token::StringLit(_))) {
          return None;
        }
        idx += 1;
      },
      | _ => idx += 1,
    }
  }

  let mut canonical = String::new();
  for (tok_idx, tok) in tokens.iter().enumerate() {
    if tok_idx > 0 {
      canonical.push('\x1f');
    }
    if let Some(slot) = import_slots.get(&tok_idx) {
      canonical.push_str(&format!("@import:{slot}"));
    } else {
      match tok {
        | Token::Ident(val) => {
          canonical.push_str("I:");
          canonical.push_str(val);
        },
        | Token::Number(val) => {
          canonical.push_str("N:");
          canonical.push_str(val);
        },
        | Token::StringLit(val) => {
          canonical.push_str("S:");
          canonical.push_str(val);
        },
        | Token::Symbol(val) => {
          canonical.push_str("P:");
          canonical.push_str(val);
        },
      }
    }
  }
  Some(CanonicalQnt { tokens: canonical, imports })
}

/// Memoized fail-closed checker determining whether a grandfathered spec was semantically modified
/// relative to base (exempting only comment/whitespace edits and import-path updates whose resolved
/// target files remain content-equivalent).
#[derive(Default)]
pub(super) struct LayoutTouchChecker {
  equiv_cache: BTreeMap<(String, String), bool>,
}

impl LayoutTouchChecker {
  pub(super) fn is_modified(&mut self, root: &Path, base: &mut BaseBlobs, path: &str) -> Result<bool, String> {
    if !base.is_touched_crate_path(path) || !base.has_path(path) {
      return Ok(false);
    }
    let mut visiting = BTreeSet::new();
    Ok(!self.specs_equivalent(root, base, path, path, &mut visiting)?)
  }

  fn specs_equivalent(
    &mut self,
    root: &Path,
    base: &mut BaseBlobs,
    base_path: &str,
    head_path: &str,
    visiting: &mut BTreeSet<(String, String)>,
  ) -> Result<bool, String> {
    let key = (base_path.to_owned(), head_path.to_owned());
    if let Some(&cached) = self.equiv_cache.get(&key) {
      return Ok(cached);
    }
    if !visiting.insert(key.clone()) {
      return Ok(false);
    }
    let matched = self.specs_equivalent_inner(root, base, base_path, head_path, visiting)?;
    visiting.remove(&key);
    self.equiv_cache.insert(key, matched);
    Ok(matched)
  }

  fn specs_equivalent_inner(
    &mut self,
    root: &Path,
    base: &mut BaseBlobs,
    base_path: &str,
    head_path: &str,
    visiting: &mut BTreeSet<(String, String)>,
  ) -> Result<bool, String> {
    let Some(before) = base.read_blob(base_path)? else {
      return Ok(false);
    };
    let Ok(now) = fs::read_to_string(root.join(head_path)) else {
      return Ok(false);
    };
    let (Some(before_can), Some(now_can)) = (canonicalize_qnt(base_path, &before), canonicalize_qnt(head_path, &now))
    else {
      return Ok(false);
    };
    if before_can.tokens != now_can.tokens || before_can.imports.len() != now_can.imports.len() {
      return Ok(false);
    }
    for (base_imp, head_imp) in before_can.imports.iter().zip(&now_can.imports) {
      if base_imp == head_imp && !base.is_touched_crate_path(base_imp) && base.has_path(base_imp) {
        continue;
      }
      if !self.specs_equivalent(root, base, base_imp, head_imp, visiting)? {
        return Ok(false);
      }
    }
    Ok(true)
  }
}
