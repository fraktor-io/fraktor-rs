// SPDX-License-Identifier: Apache-2.0
use std::{env, fs};

use super::{CohesionLock, EmbeddedBase, LOCK, measure, ratchet, report};

#[test]
fn embedded_and_file_bases_detect_a_same_count_swap() {
  const DIR: &str = "crates/sample/src";
  const ROWS: &str = "crates/sample/src sample 6\n";
  let root = env::temp_dir().join(format!("cohesion-parity-{}", std::process::id()));
  let base = root.join("base");
  let candidate = root.join("candidate");
  let names = (0..6).map(|i| format!("sample_{i}.rs")).collect::<Vec<_>>();
  let files = names.iter().map(|name| (DIR, name.as_str())).collect::<Vec<_>>();
  let embedded = EmbeddedBase { rows: ROWS, files: &files };
  for checkout in [&base, &candidate] {
    fs::create_dir_all(checkout.join("tools/syn-check")).unwrap();
    fs::write(checkout.join(LOCK), ROWS).unwrap();
    fs::create_dir_all(checkout.join(DIR)).unwrap();
    for name in &names {
      fs::write(checkout.join(DIR).join(name), "").unwrap();
    }
  }
  let candidate = candidate.canonicalize().unwrap();
  let dir = candidate.join(DIR);
  let scan = |source| {
    let limits = ratchet(&candidate, &source, &embedded).unwrap();
    let paths = fs::read_dir(&dir).unwrap().map(|entry| entry.unwrap().path()).collect();
    report(&candidate, measure(&candidate, paths), &limits, LOCK)
  };
  let explicit = || scan(CohesionLock::Base(base.join(LOCK)));
  assert!(scan(CohesionLock::Embedded).is_empty());
  assert!(explicit().is_empty());
  fs::rename(dir.join(&names[0]), dir.join("sample_swap.rs")).unwrap();
  let violations = scan(CohesionLock::Embedded);
  assert_eq!(violations, explicit(), "embedded and file-backed swap verdicts differ");
  assert_eq!(violations.len(), 1);
  assert_eq!(violations[0].message, "prefix sample_: 6 leaves, adds sample_swap.rs to a locked directory");
  fs::remove_dir_all(root).unwrap();
}
