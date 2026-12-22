// SPDX-License-Identifier: Apache-2.0
//! Reads the size of every Quint spec, the list of oversized specs and the same facts of the base
//! commit (Refs #2222).

use std::{
  collections::BTreeMap,
  fs,
  io::ErrorKind,
  path::Path,
  process::{Command, Output},
};

use quint_spec_bounds_domain::{is_unchecked_split, limit, Base, SpecSize};

/// The specs that already exceeded the ceiling when it was introduced.
pub const LIST: &str = "quint-verify/oversized-specs.lock";
const CHECKER: &str = "tools/xtask/quint-spec-bounds-domain/Cargo.toml";
/// How far a shallow clone is deepened to find the commit that made a spec too long.
const DEEPEN: &str = "--deepen=200";

type Sizes = BTreeMap<String, (String, u32)>;
type Caps = BTreeMap<String, u32>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Spec {
  pub path: String,
  pub size: SpecSize,
}

/// Everything the check judges.
#[derive(Clone, Debug, Default)]
pub struct Bounds {
  pub specs:      Vec<Spec>,
  /// The names in the list that no spec has.
  pub orphans:    Vec<String>,
  /// The list exists and has no row.
  pub empty_list: bool,
  /// The listed specs of the base that became shorter or were deleted.
  pub shrunk:     Vec<String>,
  /// The specs whose name the base does not have.
  pub added:      Vec<String>,
}

impl Bounds {
  pub fn has_unchecked_split(&self) -> bool {
    is_unchecked_split(!self.shrunk.is_empty(), !self.added.is_empty())
  }
}

fn git(root: &Path, args: &[&str]) -> Result<Output, String> {
  let mut command = Command::new("git");
  for name in ["GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"] {
    command.env_remove(name);
  }
  command.arg("-C").arg(root).args(args).output().map_err(|err| format!("cannot run git {}: {err}", args.join(" ")))
}

fn git_text(root: &Path, args: &[&str]) -> Result<String, String> {
  let output = git(root, args)?;
  if !output.status.success() {
    return Err(format!("git {}: {}", args.join(" "), String::from_utf8_lossy(&output.stderr).trim()));
  }
  String::from_utf8(output.stdout).map_err(|_| format!("git {} printed non-UTF-8 text", args.join(" ")))
}

/// The commit id of `rev`.
pub fn resolve(root: &Path, rev: &str) -> Result<String, String> {
  Ok(git_text(root, &["rev-parse", "--verify", &format!("{rev}^{{commit}}")])?.trim().to_string())
}

/// The commit this branch left `origin/main` at.
pub fn merge_base(root: &Path) -> Result<String, String> {
  Ok(git_text(root, &["merge-base", "origin/main", "HEAD"])?.trim().to_string())
}

/// Counts an unterminated last line too, like `git grep -c`.
fn count_lines(bytes: &[u8]) -> Result<u32, String> {
  let count = bytes.split_inclusive(|byte| *byte == b'\n').count();
  u32::try_from(count).map_err(|_| "a spec has too many lines".to_string())
}

fn stem(path: &str) -> &str {
  let file = path.rsplit('/').next().unwrap_or(path);
  file.strip_suffix(".qnt").unwrap_or(file)
}

fn head_sizes(root: &Path) -> Result<Sizes, String> {
  let listed = git_text(root, &["ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.qnt"])?;
  let mut sizes = Sizes::new();
  for path in listed.split('\0').filter(|path| !path.is_empty()) {
    let metadata = match fs::symlink_metadata(root.join(path)) {
      | Ok(metadata) => metadata,
      | Err(err) if err.kind() == ErrorKind::NotFound => continue,
      | Err(err) => return Err(format!("cannot read {path}: {err}")),
    };
    if !metadata.is_file() {
      return Err(format!("{path} is not a regular file"));
    }
    let bytes = fs::read(root.join(path)).map_err(|err| format!("cannot read {path}: {err}"))?;
    if bytes.contains(&b'\r') {
      return Err(format!("{path} has a carriage return: end every line with a line feed only"));
    }
    match sizes.insert(stem(path).to_string(), (path.to_string(), count_lines(&bytes)?)) {
      | Some((other, _)) if other != path => return Err(format!("{other} and {path} have the same name")),
      | _ => {},
    }
  }
  Ok(sizes)
}

fn base_sizes(root: &Path, base: &str) -> Result<Sizes, String> {
  let args = ["grep", "-z", "-c", "-a", "-e", "", base, "--", "*.qnt"];
  let output = git(root, &args)?;
  // Exit code 1 without a message means that the commit has no spec.
  if !output.status.success() && !(output.status.code() == Some(1) && output.stderr.is_empty()) {
    return Err(format!("cannot count the specs of {base}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let text = String::from_utf8(output.stdout).map_err(|_| "git grep printed a non-UTF-8 path".to_string())?;
  let mut sizes = Sizes::new();
  for line in text.lines() {
    let parsed = line.split_once('\0').and_then(|(name, count)| {
      let path = name.strip_prefix(base)?.strip_prefix(':')?;
      Some((path.to_string(), count.parse().ok()?))
    });
    let (path, lines) = parsed.ok_or_else(|| format!("cannot read the line count {line:?}"))?;
    sizes.insert(stem(&path).to_string(), (path, lines));
  }
  Ok(sizes)
}

fn parse_list(text: &str) -> Result<Caps, String> {
  let mut caps = Caps::new();
  for row in text.lines().map(str::trim).filter(|row| !row.is_empty() && !row.starts_with('#')) {
    let parsed = row.split_once(' ').and_then(|(name, cap)| Some((name, cap.parse().ok()?)));
    let (name, cap) = parsed.ok_or_else(|| format!("{LIST}: expected `<name> <cap>`, found {row:?}"))?;
    if caps.insert(name.to_string(), cap).is_some() {
      return Err(format!("{LIST}: {name} has two rows"));
    }
  }
  Ok(caps)
}

fn base_has(root: &Path, base: &str, path: &str) -> Result<bool, String> {
  Ok(!git_text(root, &["ls-tree", "--name-only", base, "--", path])?.is_empty())
}

/// The caps of the base. The change that introduces both the check and the list has none to compare
/// with, so its own rows count as those of the base.
fn base_caps(root: &Path, base: &str, head: &Caps) -> Result<Caps, String> {
  if base_has(root, base, LIST)? {
    parse_list(&git_text(root, &["show", &format!("{base}:{LIST}")])?)
  } else if base_has(root, base, CHECKER)? {
    Ok(Caps::new())
  } else {
    Ok(head.clone())
  }
}

/// Reads the working tree, and the commit `base` when there is one.
pub fn observe(root: &Path, base: Option<&str>) -> Result<Bounds, String> {
  let sizes = head_sizes(root)?;
  let list = match fs::read_to_string(root.join(LIST)) {
    | Ok(text) => Some(parse_list(&text)?),
    | Err(err) if err.kind() == ErrorKind::NotFound => None,
    | Err(err) => return Err(format!("cannot read {LIST}: {err}")),
  };
  let mut bounds = Bounds { empty_list: list.as_ref().is_some_and(Caps::is_empty), ..Bounds::default() };
  let caps = list.unwrap_or_default();
  bounds.orphans = caps.keys().filter(|name| !sizes.contains_key(*name)).cloned().collect();
  let old = match base {
    | Some(base) => Some((base_sizes(root, base)?, base_caps(root, base, &caps)?)),
    | None => None,
  };
  if let Some((old_sizes, old_caps)) = &old {
    let shorter =
      |name: &String, lines: u32| old_caps.contains_key(name) && sizes.get(name).is_none_or(|(_, now)| *now < lines);
    bounds.shrunk =
      old_sizes.iter().filter(|(name, (_, lines))| shorter(name, *lines)).map(|(n, _)| n.clone()).collect();
    bounds.added = sizes.keys().filter(|name| !old_sizes.contains_key(*name)).cloned().collect();
  }
  bounds.specs = sizes
    .iter()
    .map(|(name, (path, lines))| {
      let base = match &old {
        | None => Base::Unknown,
        | Some((old_sizes, old_caps)) => old_sizes
          .get(name)
          .map_or(Base::Absent, |(_, lines)| Base::Present { lines: *lines, cap: old_caps.get(name).copied() }),
      };
      Spec { path: path.clone(), size: SpecSize { lines: *lines, cap: caps.get(name).copied(), base } }
    })
    .collect();
  Ok(bounds)
}

/// Names the commit that made `spec` exceed its limit and the last one before it that did not.
pub fn overflow_history(root: &Path, spec: &Spec, may_fetch: bool) -> Result<String, String> {
  if may_fetch && git_text(root, &["rev-parse", "--is-shallow-repository"])?.trim() == "true" {
    git_text(root, &["fetch", "--quiet", "--no-tags", DEEPEN, "origin", &resolve(root, "HEAD")?])?;
  }
  let limit = limit(spec.size.cap);
  let commits = git_text(root, &["log", "--first-parent", "--format=%H %s", "--", &spec.path])?;
  let mut first_over = "the uncommitted change".to_string();
  for commit in commits.lines() {
    let sha = commit.split(' ').next().unwrap_or(commit);
    let blob = git(root, &["cat-file", "blob", &format!("{sha}:{}", spec.path)])?;
    let lines = if blob.status.success() { count_lines(&blob.stdout)? } else { 0 };
    if lines <= limit {
      return Ok(format!("within the limit until {commit} ({lines} lines), exceeded since {first_over}"));
    }
    first_over = format!("{commit} ({lines} lines)");
  }
  Ok(format!("exceeded since {first_over}, or earlier: the fetched history has no version within the limit"))
}
