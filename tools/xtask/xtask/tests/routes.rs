// SPDX-License-Identifier: Apache-2.0
use std::{
  io::{self, ErrorKind, Write},
  process::{Command, Stdio},
};

const CASES: &str = include_str!("cases.tsv");

fn raw(rows: &str) -> Vec<u8> {
  let zero = "0".repeat(40);
  let mut diff = Vec::new();
  for field in rows.split('\t') {
    let mut it = field.splitn(3, ':');
    let op = it.next().unwrap();
    let sha = it.next().unwrap();
    let path = it.next().unwrap();
    let record = if op == "D" {
      format!(":100644 000000 {sha} {zero} D\0{path}\0")
    } else {
      format!(":000000 100644 {zero} {sha} A\0{path}\0")
    };
    diff.extend(record.as_bytes());
  }
  diff
}

/// Returns the result of writing `diff` to the command, whether the command succeeded, and its
/// output.
fn send(event: &str, diff: &[u8], args: &[&str]) -> (io::Result<()>, bool, String) {
  let mut child = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["shadow", event])
    .args(args)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .spawn()
    .unwrap();
  let sent = child.stdin.take().unwrap().write_all(diff);
  let out = child.wait_with_output().unwrap();
  (sent, out.status.success(), String::from_utf8(out.stdout).unwrap())
}

fn cli(event: &str, diff: &[u8], args: &[&str]) -> (bool, String) {
  let (sent, ok, out) = send(event, diff, args);
  // An unsupported event exits before the diff is read, so the child may close the pipe first. The
  // exit status and the output decide the result.
  match sent {
    | Ok(()) => {},
    | Err(error) if error.kind() == ErrorKind::BrokenPipe => {},
    | Err(error) => panic!("write the diff to stdin: {error}"),
  }
  (ok, out)
}

fn case(name: &str) -> Vec<u8> {
  raw(CASES.lines().find(|l| l.split('\t').next() == Some(name)).unwrap().splitn(3, '\t').nth(2).unwrap())
}

#[test]
fn an_unsupported_event_is_rejected_before_the_diff_is_read() {
  // Larger than the pipe buffer, so the write finishes only when the command reads the diff.
  let rows: Vec<_> = (1..=12_000).map(|i| format!("A:{i:040x}:docs/{i}.md")).collect();
  let diff = raw(&rows.join("\t"));
  assert!(diff.len() > 1 << 20, "{}", diff.len());
  let (sent, ok, out) = send("pull_request", &diff, &[]);
  sent.unwrap();
  assert!(ok);
  assert!(out.starts_with("docs "), "{out}");
  let (sent, ok, out) = send("push", &diff, &[]);
  assert_eq!(sent.map_err(|error| error.kind()), Err(ErrorKind::BrokenPipe));
  assert_eq!((ok, out), (false, String::new()));
}

#[test]
fn routes() {
  for event in ["pull_request", "merge_group"] {
    for line in CASES.lines() {
      let mut cols = line.splitn(3, '\t');
      let name = cols.next().unwrap();
      let expected = cols.next().unwrap();
      let (ok, out) = cli(event, &raw(cols.next().unwrap()), &[]);
      assert!(ok, "{name}");
      assert_eq!(out.split_whitespace().next(), Some(expected), "{event} {name}");
      let actual: Vec<_> = out.split_whitespace().filter(|k| k.starts_with("heavy/")).collect();
      let all = [
        "heavy/no-std-reentry",
        "heavy/kernel-no-std",
        "heavy/embedded-link-check",
        "heavy/execution-host-link-check",
        "heavy/condition-one-coverage",
      ];
      let indices: &[usize] = match name {
        | "actor" => &[1, 2, 4],
        | "std" => &[0, 2],
        | "tokio" => &[2],
        | "typed" => &[0],
        | "testkit" => &[],
        | "kernel" => &[1, 4],
        | _ if expected == "tools" || expected == "docs" => &[],
        | _ => &[0, 1, 2, 3, 4],
      };
      assert_eq!(actual, indices.iter().map(|i| all[*i]).collect::<Vec<_>>(), "{name}");
    }
  }
}

#[test]
fn malformed_and_rebound() {
  for data in [vec![], b"invalid\0".to_vec(), case("752")[..60].to_vec()] {
    assert!(!cli("merge_group", &data, &[]).0);
  }
  let mut changed = case("752");
  changed[60] = b'0';
  assert!(cli("pull_request", &changed, &[]).1.starts_with("both "));
  assert!(!cli("push", &case("746"), &[]).0);
}

#[test]
fn partial_metadata_and_cross_owner_changes() {
  let mut partial = case("752");
  partial.truncate(partial.split(|c| *c == 0).take(2).map(|f| f.len() + 1).sum());
  for event in ["pull_request", "merge_group"] {
    assert!(cli(event, &partial, &[]).1.starts_with("tools "));
    let mut docs = case("docs");
    docs.extend(case("746"));
    let (_, summary) = cli(event, &docs, &[]);
    assert!(summary.starts_with("tools "));
    assert!(!summary.contains("docs-check"));
    assert!(summary.contains("docs-ci"));
    let mut duplicated = case("746");
    duplicated.extend(case("746"));
    assert!(!cli(event, &duplicated, &[]).0);
    let mut link = case("746");
    link[8..14].copy_from_slice(b"120000");
    assert!(cli(event, &link, &[]).1.starts_with("both "));
  }
}

#[test]
fn every_model_subset() {
  let fields = CASES.lines().find(|s| s.starts_with("752\t")).unwrap().split('\t').skip(2).collect::<Vec<_>>();
  for event in ["pull_request", "merge_group"] {
    for bits in 1..64 {
      let inputs = fields
        .iter()
        .enumerate()
        .filter_map(|(i, s)| (bits & (1 << i) != 0).then_some(*s))
        .collect::<Vec<_>>()
        .join("\t");
      assert!(cli(event, &raw(&inputs), &[]).1.starts_with("tools "), "{bits}");
    }
  }
}

#[test]
fn docs_exceptions() {
  for (path, expected) in [
    (".github/CODEOWNERS", "docs"),
    (".github/ISSUE_TEMPLATE/bug.yml", "docs"),
    (".github/foo.md", "docs"),
    ("docs/assets/logo.png", "docs"),
    ("website/index.html", "docs"),
    ("tools/doc-semantic-verify/tests/example.md", "docs"),
    ("ledger/nodes.yaml", "docs"),
    ("ledger/other.yaml", "both"),
    ("ledger/nodes.yml", "both"),
    ("ledger/tools/pekko_baseline.py", "both"),
    (".github/actions/x/a.md", "both"),
    (".github/tests/x.md", "both"),
    (".github/ISSUE_TEMPLATE/bad.sh", "both"),
    ("website/model.qnt", "both"),
    ("tools/check/tests/a.md", "both"),
    ("tools/check/src/a.md", "both"),
    ("tools/check/src/a.png", "both"),
    (".github/foo.png", "both"),
    ("docs/assets/logo.PNG", "both"),
    ("tools/xtask/xtask-domain/src/version_bump.rs", "both"),
    ("crates/fraktor-actor/tests/foo.md", "product"),
  ] {
    let mut delta = raw(&format!("A:{}:{path}", "a".repeat(40)));
    let plan = cli("pull_request", &delta, &[]).1;
    assert_eq!(plan.split_whitespace().next(), Some(expected), "{path}");
    if expected == "docs" {
      delta.extend(case("product"));
      let mixed = cli("merge_group", &delta, &[]).1;
      assert!(mixed.starts_with("product ") && !mixed.contains("docs-check") && mixed.contains("docs-ci"));
    }
  }
}

/// A ledger change takes the documentation route only while the entry is a regular file and no
/// other path of the change needs the full checks.
#[test]
fn ledger_file_routes_to_docs_only_alone_or_with_documentation() {
  let ledger = |path: &str| raw(&format!("A:{}:{path}", "a".repeat(40)));
  for event in ["pull_request", "merge_group"] {
    let (ok, alone) = cli(event, &ledger("ledger/nodes.yaml"), &[]);
    assert!(ok, "{alone}");
    assert_eq!(
      alone.split_whitespace().collect::<Vec<_>>(),
      ["docs", "trusted-base", "candidate", "docs-check", "docs-ci/hygiene",]
    );
    let mut with_docs = ledger("ledger/nodes.yaml");
    with_docs.extend(ledger("docs/foo.md"));
    assert_eq!(cli(event, &with_docs, &[]).1, alone);
    for path in ["ledger/tools/pekko_baseline.py", "ledger/other.yaml", "crates/actor/kernel/src/lib.rs"] {
      let mut mixed = ledger("ledger/nodes.yaml");
      mixed.extend(ledger(path));
      let plan = cli(event, &mixed, &[]).1;
      assert!(
        plan.starts_with("both ") && plan.contains("fast-gates") && !plan.contains("docs-check"),
        "{path}: {plan}"
      );
    }
    let mut link = ledger("ledger/nodes.yaml");
    link[8..14].copy_from_slice(b"120000");
    assert!(cli(event, &link, &[]).1.starts_with("both "));
  }
}

#[test]
fn executable_site() {
  let mut delta = raw(&format!("A:{}:website/scripts/build_site.py", "a".repeat(40)));
  delta[8..14].copy_from_slice(b"100755");
  for event in ["pull_request", "merge_group"] {
    let (ok, summary) = cli(event, &delta, &[]);
    assert!(
      ok && summary.starts_with("docs ") && summary.contains("docs-check") && summary.contains("docs-ci"),
      "{summary}"
    );
  }
}

#[test]
fn docs_targets_are_independent() {
  for (p, site, semantic) in [
    ("website/docs/intro.md", true, true),
    ("website/index.html", true, false),
    ("tools/doc-semantic-verify/src/test.rs", false, true),
    ("crates/fraktor-actor/tests/foo.md", false, false),
    ("crates/fraktor-actor/tests/foo.png", false, false),
    (".github/workflows/docs-ci.yml", true, true),
  ] {
    let mut diff = raw(&format!("A:{}:{p}", "b".repeat(40)));
    diff.extend(case("product"));
    let r = cli("pull_request", &diff, &[]).1;
    assert!(r.contains("docs-ci/hygiene") && !r.contains("docs-check"));
    assert_eq!(r.contains("docs-ci/website"), site);
    assert_eq!(r.contains("docs-ci/semantic"), semantic);
  }
}
