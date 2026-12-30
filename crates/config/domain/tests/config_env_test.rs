// SPDX-License-Identifier: Apache-2.0

//! Unit and property tests for the names of environment variables (#1017), and for the omissions that hide them
//! (#3527).

use fraktor_config_domain::env::{
  EnvLookup, ForceKeyMangling, KnownOmission, ListIndexProbe, MangleError, OmissionMemory,
};

const PREFIX: &str = "CONFIG_FORCE_";

fn key_of(name: &[u8]) -> Result<Option<Vec<u8>>, MangleError> {
  let mut buffer = vec![0xAA; name.len()];
  let length = ForceKeyMangling::mangle(name, &mut buffer)?;
  Ok(length.map(|length| buffer[..length].to_vec()))
}

fn assert_key(rest: &str, expected: &str) {
  let name = format!("{PREFIX}{rest}");
  assert_eq!(key_of(name.as_bytes()), Ok(Some(expected.as_bytes().to_vec())), "{name}");
}

#[test]
fn underscore_runs_follow_the_documented_rules() {
  assert_key("port", "port");
  assert_key("http_port", "http.port");
  assert_key("max__size", "max-size");
  assert_key("snake___case", "snake_case");
  assert_key("db_pool__max___idle_ms", "db.pool-max_idle.ms");
  assert_key("items_0", "items.0");
}

#[test]
fn runs_at_the_ends_and_an_empty_rest_follow_the_same_rules() {
  assert_key("", "");
  for (run, separator) in [("_", "."), ("__", "-"), ("___", "_")] {
    assert_key(run, separator);
    assert_key(&format!("{run}x"), &format!("{separator}x"));
    assert_key(&format!("x{run}"), &format!("x{separator}"));
  }
}

#[test]
fn four_or_more_underscores_are_rejected_everywhere() {
  for length in [4, 5, 6, 7, 40] {
    let run = "_".repeat(length);
    for rest in [run.clone(), format!("{run}x"), format!("x{run}"), format!("x_y{run}z__w")] {
      let name = format!("{PREFIX}{rest}");
      assert_eq!(key_of(name.as_bytes()), Err(MangleError::LongUnderscoreRun), "{name}");
    }
  }
}

#[test]
fn names_without_the_exact_prefix_give_nothing() {
  for name in ["", "C", "CONFIG_FORCE", "config_force_a", "XCONFIG_FORCE_a", "CONFIG-FORCE_a", "PATH", "____"] {
    assert_eq!(key_of(name.as_bytes()), Ok(None), "{name}");
  }
  // Without the prefix the buffer is not needed.
  assert_eq!(ForceKeyMangling::mangle(b"CONFIG_FORCF_a", &mut []), Ok(None));
}

#[test]
fn other_bytes_are_kept() {
  assert_key("Größe_日本", "Größe.日本");
  assert_eq!(key_of(b"CONFIG_FORCE_\xff_\x00.-"), Ok(Some(b"\xff.\x00.-".to_vec())));
}

#[test]
fn a_buffer_shorter_than_the_rest_is_rejected() {
  let name = b"CONFIG_FORCE_a__b";
  assert_eq!(ForceKeyMangling::mangle(name, &mut []), Err(MangleError::BufferTooSmall));
  assert_eq!(ForceKeyMangling::mangle(name, &mut [0; 3]), Err(MangleError::BufferTooSmall));
  assert_eq!(ForceKeyMangling::mangle(b"CONFIG_FORCE_____", &mut [0; 3]), Err(MangleError::BufferTooSmall));
  let mut buffer = [7; 6];
  assert_eq!(ForceKeyMangling::mangle(name, &mut buffer), Ok(Some(3)));
  assert_eq!(buffer, [b'a', b'-', b'b', 7, 7, 7]);
  assert_eq!(ForceKeyMangling::mangle(b"CONFIG_FORCE_", &mut []), Ok(Some(0)));
}

/// The rules read as a table: split at the kept bytes and translate each run as a whole.
fn expected_key(rest: &str) -> Result<Option<Vec<u8>>, MangleError> {
  let mut key = String::new();
  let mut run = 0;
  for character in rest.chars().chain(['\n']) {
    if character == '_' {
      run += 1;
      continue;
    }
    key.push_str(match run {
      | 0 => "",
      | 1 => ".",
      | 2 => "-",
      | 3 => "_",
      | _ => return Err(MangleError::LongUnderscoreRun),
    });
    run = 0;
    key.push(character);
  }
  key.pop();
  Ok(Some(key.into_bytes()))
}

#[test]
fn every_short_rest_matches_the_table_of_runs() {
  for length in 0..=9_u32 {
    for code in 0..3_u32.pow(length) {
      let rest: String = (0..length).map(|place| ['_', 'a', '.'][(code / 3_u32.pow(place) % 3) as usize]).collect();
      assert_eq!(key_of(format!("{PREFIX}{rest}").as_bytes()), expected_key(&rest), "{rest}");
    }
  }
}

fn probe(set: &[u64]) -> (Vec<u64>, u64) {
  let mut probe = ListIndexProbe::new();
  let mut asked = Vec::new();
  while let Some(index) = probe.index() {
    asked.push(index);
    probe.record(set.contains(&index));
  }
  (asked, probe.count())
}

#[test]
fn probe_stops_at_the_first_gap() {
  assert_eq!(probe(&[]), (vec![0], 0));
  assert_eq!(probe(&[0]), (vec![0, 1], 1));
  assert_eq!(probe(&[0, 1, 2]), (vec![0, 1, 2, 3], 3));
  // Variables behind a gap are never asked for.
  assert_eq!(probe(&[1, 2]), (vec![0], 0));
  assert_eq!(probe(&[0, 1, 3, 4, u64::MAX]), (vec![0, 1, 2], 2));
}

#[test]
fn a_long_list_is_collected_completely() {
  let set: Vec<u64> = (0..300).collect();
  let (asked, count) = probe(&set);
  assert_eq!(asked, (0..=300).collect::<Vec<_>>());
  assert_eq!(count, 300);
}

#[test]
fn a_stopped_probe_does_not_change() {
  assert_eq!(ListIndexProbe::default(), ListIndexProbe::new());
  let mut probe = ListIndexProbe::new();
  probe.record(true);
  probe.record(false);
  let stopped = probe;
  for present in [true, false, true] {
    probe.record(present);
    assert_eq!(probe, stopped);
    assert_eq!((probe.index(), probe.count()), (None, 1));
  }
}

#[test]
fn only_a_nested_field_exposes_its_variable() {
  assert_eq!([0, 1, 2, usize::MAX].map(EnvLookup::exposes_omission), [false, false, true, true]);
}

#[test]
fn a_reference_shares_its_omissions_outside_merge_layers() {
  let field = OmissionMemory::Shared;
  assert!(field.follow().enter_container().follow().is_shared());
  let layer = field.enter_layer();
  assert!(!layer.is_shared());
  assert!(layer.enter_container().is_shared());
  assert!(!layer.enter_container().enter_layer().is_shared());
  // Behind a reference of the layer, a list does not share again.
  assert!(!layer.follow().enter_container().follow().enter_layer().enter_container().is_shared());
}

#[test]
fn the_first_reader_that_shares_settles_the_path() {
  for is_gone in [false, true] {
    for first in [false, true] {
      assert_eq!(OmissionMemory::Shared.passes_over(is_gone, Some(first)), first);
      assert_eq!(OmissionMemory::Layer.passes_over(is_gone, Some(first)), is_gone);
      assert_eq!(OmissionMemory::Apart.passes_over(is_gone, Some(first)), is_gone);
    }
    assert_eq!(OmissionMemory::Shared.passes_over(is_gone, None), is_gone);
  }
}

#[test]
fn a_private_omission_holds_until_a_variable_may_have_become_visible() {
  let shared = KnownOmission::found(true, 0, 3, 2);
  assert!(!shared.is_private());
  assert_eq!(shared.reuse(false, true, 4, 1), Some(shared));
  assert_eq!(shared.reuse(false, false, 3, 2), None);
  for private in [KnownOmission::found(false, 0, 3, 2), KnownOmission::found(true, 1, 3, 2)] {
    assert!(private.is_private());
    assert_eq!(private.reuse(false, false, 3, 2), Some(private));
    assert_eq!(private.reuse(false, false, 4, 2), None);
    assert_eq!(private.reuse(false, false, 3, 1), None);
    assert_eq!(private.reuse(false, true, 3, 2), None);
  }
}

#[test]
fn a_child_lost_by_its_parent_is_final_for_every_reader() {
  for known in [KnownOmission::Shared, KnownOmission::found(false, 0, 3, 2)] {
    for shares in [false, true] {
      assert_eq!(known.reuse(true, shares, 3, 2), Some(KnownOmission::Shared));
      assert_eq!(known.reuse(true, shares, u64::MAX, usize::MAX), Some(KnownOmission::Shared));
    }
  }
}
