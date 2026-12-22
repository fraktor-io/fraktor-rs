// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn git(root: &Path, args: &[&str]) {
  assert!(Command::new("git").args(args).current_dir(root).status().unwrap().success(), "git {args:?}");
}

fn md_links(root: &Path) -> Output {
  Command::new(env!("CARGO_BIN_EXE_xtask")).arg("md-links").current_dir(root).output().unwrap()
}

const GUIDE: &str = "# Guide

[same](other.md) [cross](other.ja.md) [switcher](guide.ja.md) [broken](missing.md)
[web](https://example.invalid/missing.md) [mail](mailto:someone@example.invalid) [anchor](#guide)
Inline `[code](missing-inline.md)` is text.

```md
[fenced](missing-fenced.md)
```

    [indented](missing-indented.md)

Use [ref] and ![image](img/missing.png).
[dir](../tools/) [rooted](/docs/other.md) [escape](../../outside.md) [encoded](with%20space.md)
[query](other.md?plain=1#section) [case](OTHER.md)

[ref]: missing-ref.md

Write to <someone@example.invalid>, see the note[^note].

[^note]: footnote

Other URIs: [ftp](ftp://example.invalid/missing.md) [host](//example.invalid/missing.md) [tel](tel:+10000000000)
";

const GUIDE_JA: &str = "# ガイド

[英語](other.md) [単一言語](solo.md) [切り替え](guide.md) [同じ言語](other.ja.md#節)
";

#[test]
fn reports_each_violation_with_its_fix() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "docs/guide.md", GUIDE);
  write(root, "docs/guide.ja.md", GUIDE_JA);
  for page in ["docs/other.md", "docs/other.ja.md", "docs/solo.md", "docs/with space.md", "tools/run.sh"] {
    write(root, page, "# Page\n");
  }
  write(root, "ignored/notes.md", "[broken](nowhere.md)\n");
  write(root, ".gitignore", "ignored/\n");
  #[cfg(unix)]
  std::os::unix::fs::symlink("docs/guide.md", root.join("LINKED.md")).unwrap();
  git(root, &["add", "-A"]);
  let output = md_links(root);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    [
      "docs/guide.ja.md:3: ja-to-en: (other.md) link the Japanese page docs/other.ja.md instead",
      "docs/guide.md:3: en-to-ja: (other.ja.md) link the English page docs/other.md instead",
      "docs/guide.md:3: missing: (missing.md) docs/missing.md is not a tracked file or directory",
      "docs/guide.md:13: missing: (missing-ref.md) docs/missing-ref.md is not a tracked file or directory",
      "docs/guide.md:13: missing: (img/missing.png) docs/img/missing.png is not a tracked file or directory",
      "docs/guide.md:14: missing: (../../outside.md) ../../outside.md is not a tracked file or directory",
      "docs/guide.md:15: missing: (OTHER.md) docs/OTHER.md is not a tracked file or directory",
      "md-links: 7 violation(s)",
      "",
    ]
    .join("\n")
  );
}

#[test]
fn accepts_a_clean_tree() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "README.md", "English | [日本語](README.ja.md)\n\n[guide](docs/guide.md)\n");
  write(root, "README.ja.md", "[English](README.md) | 日本語\n\n[ガイド](docs/guide.ja.md)\n");
  write(root, "docs/guide.md", "[home](../README.md)\n");
  write(root, "docs/guide.ja.md", "[ホーム](../README.ja.md)\n");
  git(root, &["add", "-A"]);
  let output = md_links(root);
  assert_eq!(String::from_utf8_lossy(&output.stderr), "");
  assert!(output.status.success());
}

#[cfg(unix)]
#[test]
fn rejects_a_symlink_whose_target_is_not_checked() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "content.txt", "[bad](missing.md)\n");
  write(root, "docs/page.md", "# Page\n");
  std::os::unix::fs::symlink("content.txt", root.join("README.md")).unwrap();
  std::os::unix::fs::symlink("docs/page.md", root.join("PAGE.md")).unwrap();
  git(root, &["add", "-A"]);
  let output = md_links(root);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "README.md: unchecked-symlink: (content.txt) link a tracked Markdown file that is checked itself\n\
     md-links: 1 violation(s)\n"
  );
}

#[cfg(unix)]
#[test]
fn fails_when_a_listed_markdown_file_cannot_be_inspected() {
  use std::os::unix::fs::PermissionsExt;
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(root, "locked/page.md", "[broken](missing.md)\n");
  git(root, &["add", "-A"]);
  let locked = root.join("locked");
  fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
  let output = md_links(root);
  fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(String::from_utf8(output.stderr).unwrap(), "locked/page.md: Permission denied (os error 13)\n");
}

#[test]
fn rejects_old_crate_paths_in_markdown_and_non_markdown_indexed_files() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  git(root, &["init", "-q"]);
  write(
    root,
    "docs/guide.md",
    "# Guide\n\nBadges: https://crates.io/crates/fraktor-actor and https://lib.rs/crates/fraktor-actor-kernel\n",
  );
  write(root, "website/docs/assets/lang-switch.js", "// see crates/fraktor-actor-kernel/src/lib.rs\n");
  git(root, &["add", "-A"]);

  let output = md_links(root);
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.contains("website/docs/assets/lang-switch.js:1:"), "{stderr}");
  assert!(!stderr.contains("docs/guide.md"), "crates.io and lib.rs URLs must not fail: {stderr}");

  // Markdown file containing an unlisted old crate path is also rejected by md-links.
  fs::remove_file(root.join("website/docs/assets/lang-switch.js")).unwrap();
  write(root, "docs/guide.md", "# Guide\n\nSee crates/fraktor-actor-kernel/src/lib.rs\n");
  git(root, &["add", "-A"]);
  let md_out = md_links(root);
  assert_eq!(md_out.status.code(), Some(1));
  let md_err = String::from_utf8(md_out.stderr).unwrap();
  assert!(md_err.contains("docs/guide.md:3:"), "{md_err}");

  // Kills E5: md-links must also reject allowlist count mismatches and stale entries.
  write(
    root,
    "tools/xtask/old-crate-paths.json",
    "{\"entries\":[{\"path\":\"docs/guide.md\",\"category\":\"historical\",\"reason\":\"doc\",\"old_path_lines\":1}]}\n",
  );
  write(
    root,
    "docs/guide.md",
    "# Guide\n\nSee crates/fraktor-actor-kernel/src/lib.rs\nAnd crates/fraktor-actor-kernel/Cargo.toml\n",
  );
  git(root, &["add", "-A"]);
  let mismatch_out = md_links(root);
  assert_eq!(mismatch_out.status.code(), Some(1));
  let mismatch_err = String::from_utf8(mismatch_out.stderr).unwrap();
  assert!(mismatch_err.contains("old crate path line count mismatch"), "{mismatch_err}");

  write(root, "docs/guide.md", "# Guide\n\nUpdated to crates/actor/kernel/src/lib.rs\n");
  git(root, &["add", "-A"]);
  let stale_out = md_links(root);
  assert_eq!(stale_out.status.code(), Some(1));
  let stale_err = String::from_utf8(stale_out.stderr).unwrap();
  assert!(stale_err.contains("stale allowlist entry `docs/guide.md`"), "{stale_err}");
}
