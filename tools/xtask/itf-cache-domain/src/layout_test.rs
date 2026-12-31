// SPDX-License-Identifier: Apache-2.0
use super::{layout_verdict, placement_verdict, LayoutFacts, LayoutVerdict, PlacementVerdict};

#[test]
fn placement_verdict_accepts_only_ids_and_traces_of_the_stem() {
  let place =
    |stem: &str, entry_id: &str, trace: &str| placement_verdict(stem.as_bytes(), entry_id.as_bytes(), trace.as_bytes());
  assert_eq!(place("demo", "demo/init", "itf-cache/traces/demo/init.itf.json"), PlacementVerdict::Owned);
  assert_eq!(place("demo", "demo/mutant/Bug", "itf-cache/traces/demo/mutant/Bug.itf.json"), PlacementVerdict::Owned);
  for entry_id in ["", "demo", "/demo/init", "demo_more/init", "other/init", "other/demo/init", "dem/init"] {
    let verdict = place("demo", entry_id, "itf-cache/traces/demo/init.itf.json");
    assert_eq!(verdict, PlacementVerdict::ForeignEntry, "{entry_id:?}");
  }
  for trace in [
    "",
    "itf-cache/traces/",
    "itf-cache/traces/demo",
    "itf-cache/traces/demo_more/init.itf.json",
    "itf-cache/traces/other/init.itf.json",
    "itf-cache/traces/other/demo/init.itf.json",
    "/itf-cache/traces/demo/init.itf.json",
    "demo/init.itf.json",
    "../outside.json",
  ] {
    assert_eq!(place("demo", "demo/init", trace), PlacementVerdict::ForeignTrace, "{trace:?}");
  }
}

#[test]
fn layout_verdict_reports_the_first_fault() {
  let valid = LayoutFacts {
    legacy_manifest_present: false,
    manifest_files:          1,
    stray_files:             0,
    empty_manifests:         0,
    foreign_entries:         0,
    duplicate_entries:       0,
    orphan_traces:           0,
  };
  assert_eq!(layout_verdict(valid), LayoutVerdict::Valid);
  assert_eq!(layout_verdict(LayoutFacts { manifest_files: u32::MAX, ..valid }), LayoutVerdict::Valid);
  // From the last fault to the first: each new one hides those before it.
  let mut facts = LayoutFacts { orphan_traces: 1, ..valid };
  assert_eq!(layout_verdict(facts), LayoutVerdict::OrphanTraces);
  facts.duplicate_entries = 1;
  assert_eq!(layout_verdict(facts), LayoutVerdict::DuplicateEntries);
  facts.foreign_entries = u32::MAX;
  assert_eq!(layout_verdict(facts), LayoutVerdict::ForeignEntries);
  facts.empty_manifests = 1;
  assert_eq!(layout_verdict(facts), LayoutVerdict::EmptyManifests);
  facts.manifest_files = 0;
  assert_eq!(layout_verdict(facts), LayoutVerdict::NoManifests);
  facts.stray_files = 1;
  assert_eq!(layout_verdict(facts), LayoutVerdict::StrayFiles);
  facts.legacy_manifest_present = true;
  assert_eq!(layout_verdict(facts), LayoutVerdict::LegacyManifest);
}
