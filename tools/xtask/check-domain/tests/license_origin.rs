// SPDX-License-Identifier: Apache-2.0
//! Which fact decides each verdict about an upstream notice, and which fault is named first
//! (#4168).
use check_domain::license_origin::{
  gain_verdict, keep_verdict, original_verdict, row_reserves, swap_verdict, Evidence, GainVerdict, Holder, KeepVerdict,
  Kept, ManifestRow, NoticeLine, Origin, OriginalVerdict, Provenance, Sources, SwapVerdict, Versions,
};

const TEXT: NoticeLine = NoticeLine { holder: Holder::Nobody, stays: true };
const LIGHTBEND: NoticeLine = NoticeLine { holder: Holder::Lightbend, stays: false };
const SHARED: NoticeLine = NoticeLine { holder: Holder::Shared, stays: false };
const NETTY: NoticeLine = NoticeLine { holder: Holder::Other, stays: false };
const UNTIED: Origin = Origin { own: Evidence::Nothing, root: Evidence::Nothing };
const GUESSES: [Evidence; 2] = [Evidence::GenericWords, Evidence::EqualName];
const PROOFS: [Evidence; 3] = [Evidence::NamesPekko, Evidence::Ledger, Evidence::PortMarker];
const ASF_ONLY: Sources = Sources { lightbend: false, named: true, rendered: true };

#[test]
fn only_evidence_that_names_pekko_gains_a_lightbend_notice() {
  let gain = |own, root| gain_verdict(&[TEXT, LIGHTBEND], &[TEXT], Some(Origin { own, root }));
  for own in PROOFS {
    assert_eq!(gain(own, Evidence::Nothing), GainVerdict::Accepted, "{own:?}");
  }
  for own in [Evidence::Nothing, GUESSES[0], GUESSES[1]] {
    assert_eq!(gain(own, Evidence::NamesPekko), GainVerdict::Unproven, "{own:?}");
    assert_eq!(gain(own, Evidence::PortMarker), GainVerdict::Accepted, "{own:?}");
  }
}

#[test]
fn a_notice_that_names_lightbend_beside_others_needs_evidence_too() {
  assert_eq!(gain_verdict(&[SHARED], &[NETTY], Some(UNTIED)), GainVerdict::Unproven);
  assert_eq!(gain_verdict(&[SHARED], &[], None), GainVerdict::ReadOrigin);
  assert_eq!(gain_verdict(&[SHARED], &[TEXT, LIGHTBEND], None), GainVerdict::Accepted);
  assert_eq!(gain_verdict(&[NETTY, TEXT], &[], None), GainVerdict::Accepted);
}

#[test]
fn only_a_self_authored_apache_row_reserves_nothing() {
  for (self_authored, apache) in [(false, false), (false, true), (true, false), (true, true)] {
    let row = ManifestRow { self_authored, apache };
    assert_eq!(row_reserves(row), !(self_authored && apache));
    let verdict = original_verdict(Some(row), &[], None);
    assert_eq!(verdict == OriginalVerdict::ReservedRow, row_reserves(row));
  }
}

#[test]
fn a_guess_keeps_the_notice_of_a_reviewed_original() {
  let verdict = |base, own| {
    let now = Origin { own, ..UNTIED };
    original_verdict(None, &[TEXT, LIGHTBEND], Some(Versions { base, now }))
  };
  assert_eq!(verdict(None, Evidence::Nothing), OriginalVerdict::Accepted);
  assert_eq!(verdict(Some(UNTIED), Evidence::Nothing), OriginalVerdict::Accepted);
  for own in GUESSES.into_iter().chain(PROOFS) {
    assert_eq!(verdict(None, own), OriginalVerdict::TiedToPekko, "{own:?}");
    assert_eq!(verdict(Some(Origin { own, ..UNTIED }), Evidence::Nothing), OriginalVerdict::TiedToPekko, "{own:?}");
  }
}

#[test]
fn a_self_authored_row_does_not_replace_the_question_for_the_origin() {
  let row = Some(ManifestRow { self_authored: true, apache: true });
  let verdict = |versions| original_verdict(row, &[TEXT, LIGHTBEND], versions);
  assert_eq!(verdict(None), OriginalVerdict::ReadOrigin);
  assert_eq!(verdict(Some(Versions { base: Some(UNTIED), now: UNTIED })), OriginalVerdict::Accepted);
  for own in GUESSES.into_iter().chain(PROOFS) {
    let tied = Origin { own, ..UNTIED };
    for (base, now) in [(tied, tied), (tied, UNTIED), (UNTIED, tied)] {
      assert_eq!(verdict(Some(Versions { base: Some(base), now })), OriginalVerdict::TiedToPekko, "{base:?} {now:?}");
    }
  }
}

#[test]
fn a_notice_of_another_holder_never_becomes_original() {
  for before in [&[LIGHTBEND, NETTY][..], &[SHARED], &[NETTY], &[TEXT], &[]] {
    assert_eq!(original_verdict(None, before, None), OriginalVerdict::OtherHolder, "{before:?}");
  }
  assert_eq!(original_verdict(None, &[LIGHTBEND], None), OriginalVerdict::ReadOrigin);
}

const FREE: Provenance = Provenance { origin: UNTIED, row: None, lightbend: false };
const RESERVED: Option<ManifestRow> = Some(ManifestRow { self_authored: false, apache: true });
const SELF_AUTHORED: Option<ManifestRow> = Some(ManifestRow { self_authored: true, apache: true });

fn keep(base: Provenance, now: Provenance) -> KeepVerdict {
  keep_verdict(&[TEXT, LIGHTBEND], &[TEXT, LIGHTBEND], Some(Kept { base, now }))
}

fn with(own: Evidence, root: Evidence) -> Provenance {
  Provenance { origin: Origin { own, root }, ..FREE }
}

#[test]
fn a_kept_notice_keeps_the_strength_of_the_evidence() {
  let none = with(Evidence::Nothing, Evidence::NamesPekko);
  let ported = with(Evidence::Nothing, Evidence::PortMarker);
  for proof in PROOFS.map(|own| with(own, Evidence::Nothing)).into_iter().chain([ported]) {
    for guess in GUESSES.map(|own| with(own, Evidence::Nothing)) {
      assert_eq!(keep(proof, guess), KeepVerdict::EvidenceLost, "{proof:?} {guess:?}");
      assert_eq!(keep(guess, proof), KeepVerdict::Accepted, "{proof:?} {guess:?}");
      assert_eq!(keep(guess, none), KeepVerdict::EvidenceLost, "{guess:?}");
    }
    assert_eq!(keep(proof, none), KeepVerdict::EvidenceLost, "{proof:?}");
    assert_eq!(keep(proof, ported), KeepVerdict::Accepted, "{proof:?}");
  }
  assert_eq!(keep(FREE, none), KeepVerdict::Accepted);
}

#[test]
fn a_kept_notice_keeps_a_reserved_row_unless_evidence_takes_its_place() {
  let reserved = Provenance { row: RESERVED, ..FREE };
  for row in [None, SELF_AUTHORED] {
    assert_eq!(keep(reserved, Provenance { row, ..FREE }), KeepVerdict::EvidenceLost, "{row:?}");
    assert_eq!(keep(Provenance { row, ..FREE }, FREE), KeepVerdict::Accepted, "{row:?}");
  }
  assert_eq!(keep(reserved, with(Evidence::GenericWords, Evidence::Nothing)), KeepVerdict::Accepted);
}

#[test]
fn a_kept_notice_keeps_an_upstream_file_of_lightbend() {
  let asf_only = with(Evidence::PortMarker, Evidence::Nothing);
  let lightbend = Provenance { lightbend: true, ..asf_only };
  assert_eq!(keep(lightbend, asf_only), KeepVerdict::SourceLost);
  assert_eq!(keep(lightbend, FREE), KeepVerdict::EvidenceLost);
  for (base, now) in [(asf_only, lightbend), (lightbend, lightbend), (asf_only, asf_only)] {
    assert_eq!(keep(base, now), KeepVerdict::Accepted);
  }
}

#[test]
fn provenance_matters_only_while_the_notice_of_lightbend_stays() {
  let lost = Some(Kept { base: with(Evidence::Ledger, Evidence::Nothing), now: FREE });
  for (before, now) in [(&[TEXT, LIGHTBEND][..], &[TEXT][..]), (&[NETTY], &[LIGHTBEND]), (&[LIGHTBEND], &[])] {
    assert_eq!(keep_verdict(before, now, lost), KeepVerdict::Accepted);
    assert_eq!(keep_verdict(before, now, None), KeepVerdict::Accepted);
  }
  assert_eq!(keep_verdict(&[SHARED], &[LIGHTBEND], None), KeepVerdict::ReadProvenance);
  assert_eq!(keep_verdict(&[SHARED], &[LIGHTBEND], lost), KeepVerdict::EvidenceLost);
}

#[test]
fn a_swap_names_the_first_rule_it_breaks() {
  let gone = NoticeLine { stays: false, ..TEXT };
  for (before, now, sources, expected) in [
    (&[TEXT][..], &[][..], None, SwapVerdict::NoLightbendBefore),
    (&[LIGHTBEND, gone], &[], None, SwapVerdict::NoAsfNotice),
    (&[LIGHTBEND, gone], &[TEXT, SHARED], None, SwapVerdict::NoAsfNotice),
    (&[LIGHTBEND, gone], &[TEXT], None, SwapVerdict::OtherNoticeLost),
    (&[SHARED], &[TEXT], Some(ASF_ONLY), SwapVerdict::OtherNoticeLost),
    (&[TEXT, LIGHTBEND], &[TEXT], None, SwapVerdict::ReadSources),
    (
      &[TEXT, LIGHTBEND],
      &[TEXT],
      Some(Sources { lightbend: true, named: false, rendered: false }),
      SwapVerdict::LightbendSource,
    ),
    (&[LIGHTBEND], &[TEXT], Some(Sources { named: false, ..ASF_ONLY }), SwapVerdict::NoNamedSource),
    (&[LIGHTBEND], &[TEXT], Some(Sources { rendered: false, ..ASF_ONLY }), SwapVerdict::OtherSource),
    (&[TEXT, LIGHTBEND], &[TEXT], Some(ASF_ONLY), SwapVerdict::Accepted),
  ] {
    assert_eq!(swap_verdict(before, now, sources), expected, "{before:?} {now:?} {sources:?}");
  }
}
