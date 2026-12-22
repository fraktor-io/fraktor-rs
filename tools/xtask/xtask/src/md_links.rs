// SPDX-License-Identifier: Apache-2.0
use std::{collections::HashSet, env, fs, io::ErrorKind, path::Path, process::Command};

use md_links_domain::{verdict, Lang, Link, Target, Verdict};
use pulldown_cmark::{Event, LinkType, Options, Parser, Tag};

/// Tracked and untracked-but-not-ignored files that exist in the working tree.
///
/// Existence is decided from this set rather than the file system, so a case-insensitive
/// checkout or an ignored local directory never accepts a link that fails on Linux CI.
struct Tree {
  files: HashSet<String>,
  dirs:  HashSet<String>,
}

impl Tree {
  fn load() -> Result<Self, String> {
    let output = Command::new("git")
      .args(["ls-files", "-z", "--cached", "--others", "--exclude-standard"])
      .output()
      .map_err(|e| format!("git ls-files: {e}"))?;
    if !output.status.success() {
      return Err(format!("git ls-files: {}", String::from_utf8_lossy(&output.stderr)));
    }
    let listed = String::from_utf8(output.stdout).map_err(|e| format!("git ls-files: {e}"))?;
    let mut files = HashSet::new();
    for path in listed.split('\0').filter(|p| !p.is_empty()) {
      match Path::new(path).symlink_metadata() {
        | Ok(_) => {
          files.insert(path.to_string());
        },
        | Err(e) if e.kind() == ErrorKind::NotFound => {},
        | Err(e) => return Err(format!("{path}: {e}")),
      }
    }
    let mut dirs = HashSet::from([String::new()]);
    for file in &files {
      let mut rest = file.as_str();
      while let Some((parent, _)) = rest.rsplit_once('/') {
        if !dirs.insert(parent.to_string()) {
          break;
        }
        rest = parent;
      }
    }
    Ok(Self { files, dirs })
  }

  fn tracked(&self, path: &str) -> bool {
    self.files.contains(path) || self.dirs.contains(path)
  }
}

fn lang(path: &str) -> Lang {
  if path.ends_with(".ja.md") {
    Lang::Ja
  } else {
    Lang::En
  }
}

fn counterpart(path: &str) -> Option<String> {
  match path.strip_suffix(".ja.md") {
    | Some(stem) => Some(format!("{stem}.md")),
    | None => path.strip_suffix(".md").map(|stem| format!("{stem}.ja.md")),
  }
}

fn percent_decode(raw: &str) -> String {
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    let hex =
      bytes.get(i + 1..i + 3).and_then(|h| std::str::from_utf8(h).ok()).and_then(|h| u8::from_str_radix(h, 16).ok());
    match (bytes[i], hex) {
      | (b'%', Some(byte)) => {
        out.push(byte);
        i += 3;
      },
      | (byte, _) => {
        out.push(byte);
        i += 1;
      },
    }
  }
  String::from_utf8_lossy(&out).into_owned()
}

/// A URI with a scheme (RFC 3986 `ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ) ":"`) or a
/// scheme-relative `//host` reference points outside the repository.
fn is_uri(dest: &str) -> bool {
  let scheme = dest.split_once(':').map(|(scheme, _)| scheme);
  dest.starts_with("//")
    || scheme.is_some_and(|s| {
      s.starts_with(|c: char| c.is_ascii_alphabetic())
        && s.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    })
}

fn parent(path: &str) -> &str {
  path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

/// Joins `rel` onto the repository directory `base`, or `None` when the result escapes the root.
fn join(base: &str, rel: &str) -> Option<String> {
  let mut parts: Vec<&str> = base.split('/').filter(|p| !p.is_empty()).collect();
  for part in rel.split('/') {
    match part {
      | "" | "." => {},
      | ".." => {
        parts.pop()?;
      },
      | name => parts.push(name),
    }
  }
  Some(parts.join("/"))
}

/// Resolves a link destination against the source file, or `None` when the link is not a
/// repository path (a URI or a same-file anchor). `Err` holds a path that escapes the root.
fn resolve(source: &str, dest: &str) -> Option<Result<String, ()>> {
  if dest.is_empty() || dest.starts_with('#') || is_uri(dest) {
    return None;
  }
  let path = percent_decode(dest.split(['#', '?']).next().unwrap_or_default());
  let joined = match path.strip_prefix('/') {
    | Some(rooted) => join("", rooted),
    | None => join(parent(source), &path),
  };
  Some(joined.ok_or(()))
}

/// A Markdown symlink is skipped only when it points at a Markdown file that is checked itself.
fn symlink_finding(tree: &Tree, source: &str) -> Result<Option<String>, String> {
  let link = fs::read_link(source).map_err(|e| format!("{source}: {e}"))?;
  let raw = link.to_string_lossy();
  let target = if link.is_absolute() { None } else { join(parent(source), &raw) };
  let checked =
    target.as_deref().is_some_and(|t| t.ends_with(".md") && tree.files.contains(t) && !Path::new(t).is_symlink());
  Ok(
    (!checked)
      .then(|| format!("{source}: unchecked-symlink: ({raw}) link a tracked Markdown file that is checked itself")),
  )
}

fn judge(tree: &Tree, source: &str, target: &str) -> Verdict {
  let kind = match target {
    | t if t.ends_with(".ja.md") => Target::Markdown(Lang::Ja),
    | t if t.ends_with(".md") => Target::Markdown(Lang::En),
    | _ => Target::Other,
  };
  let ja_sibling =
    kind == Target::Markdown(Lang::En) && counterpart(target).is_some_and(|sibling| tree.files.contains(&sibling));
  verdict(Link {
    source: lang(source),
    target: kind,
    tracked: tree.tracked(target),
    ja_sibling,
    counterpart: counterpart(source).as_deref() == Some(target),
  })
}

fn advice(verdict: Verdict, target: &str) -> String {
  match verdict {
    | Verdict::JaToEn => format!("link the Japanese page {} instead", counterpart(target).unwrap_or_default()),
    | Verdict::EnToJa => format!("link the English page {} instead", counterpart(target).unwrap_or_default()),
    | _ => format!("{target} is not a tracked file or directory"),
  }
}

fn check_file(tree: &Tree, source: &str, text: &str) -> Vec<String> {
  let mut found = vec![];
  let options = Options::ENABLE_TABLES | Options::ENABLE_FOOTNOTES;
  for (event, range) in Parser::new_ext(text, options).into_offset_iter() {
    let dest = match event {
      | Event::Start(Tag::Link { link_type: LinkType::Email, .. }) => continue,
      | Event::Start(Tag::Link { dest_url, .. } | Tag::Image { dest_url, .. }) => dest_url,
      | _ => continue,
    };
    let result = match resolve(source, &dest) {
      | None => continue,
      | Some(Ok(target)) => (judge(tree, source, &target), target),
      | Some(Err(())) => (Verdict::Missing, dest.to_string()),
    };
    if let (verdict @ (Verdict::Missing | Verdict::JaToEn | Verdict::EnToJa), target) = result {
      let line = text[..range.start].matches('\n').count() + 1;
      found.push(format!("{source}:{line}: {}: ({dest}) {}", verdict.code(), advice(verdict, &target)));
    }
  }
  found
}

fn emit_normalized_key_warnings(entries: &[(String, usize)]) {
  if entries.is_empty() {
    return;
  }
  let count = entries.len();
  for (path, lines) in entries {
    eprintln!(
      "warning[normalized-crate-path-key]: {path}: {lines} line(s) match crates by package-name paths; match real \
       crate paths instead (#2335)"
    );
  }
  eprintln!("warnings by rule: normalized-crate-path-key={count}");
  if env::var("GITHUB_ACTIONS").as_deref() == Ok("true") {
    let allowlist_rel = crate::workspace_crates::layout_guard::ALLOWLIST_REL;
    println!(
      "::warning file={allowlist_rel},title=Normalized crate-path key debt::{count} file(s) still match crates by \
       package-name paths in {allowlist_rel}; match real crate paths instead (#2335)."
    );
  }
}

/// Checks every relative link in the Markdown files of the repository rooted at the working
/// directory.
pub fn run() -> Result<(), String> {
  let tree = Tree::load()?;
  let mut sources: Vec<&String> = tree.files.iter().filter(|p| p.ends_with(".md")).collect();
  sources.sort();
  let mut violations = 0;
  for source in &sources {
    let findings = if Path::new(source).is_symlink() {
      symlink_finding(&tree, source)?.into_iter().collect()
    } else {
      check_file(&tree, source, &fs::read_to_string(source).map_err(|e| format!("{source}: {e}"))?)
    };
    for finding in findings {
      eprintln!("{finding}");
      violations += 1;
    }
  }
  let report = crate::workspace_crates::layout_guard::check_all_old_path_refs(Path::new("."))?;
  for finding in report.violations {
    eprintln!("{finding}");
    violations += 1;
  }
  emit_normalized_key_warnings(&report.normalized_keys);
  if violations == 0 {
    Ok(())
  } else {
    Err(format!("md-links: {violations} violation(s)"))
  }
}
