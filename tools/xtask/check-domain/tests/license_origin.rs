// SPDX-License-Identifier: Apache-2.0
//! Which fact decides each verdict about an upstream notice, and which fault is named first
//! (#4168).
use check_domain::license_origin::{
  gain_verdict, original_verdict, row_reserves, swap_verdict, Evidence, GainVerdict, Holder, ManifestRow, NoticeLine,
  Origin, OriginalVerdict, Sources, SwapVerdict, Versions,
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
    let verdict = original_verdict(Some(row), true, &[], None);
    assert_eq!(verdict == OriginalVerdict::ReservedRow, row_reserves(row));
  }
}

#[test]
fn a_guess_keeps_the_notice_of_a_reviewed_original() {
  let verdict = |base, own| {
    let now = Origin { own, ..UNTIED };
    original_verdict(None, false, &[TEXT, LIGHTBEND], Some(Versions { base, now }))
  };
  assert_eq!(verdict(None, Evidence::Nothing), OriginalVerdict::Accepted);
  assert_eq!(verdict(Some(UNTIED), Evidence::Nothing), OriginalVerdict::Accepted);
  for own in GUESSES.into_iter().chain(PROOFS) {
    assert_eq!(verdict(None, own), OriginalVerdict::TiedToPekko, "{own:?}");
    assert_eq!(verdict(Some(Origin { own, ..UNTIED }), Evidence::Nothing), OriginalVerdict::TiedToPekko, "{own:?}");
  }
}

#[test]
fn a_notice_of_another_holder_never_becomes_original() {
  for before in [&[LIGHTBEND, NETTY][..], &[SHARED], &[NETTY], &[TEXT], &[]] {
    assert_eq!(original_verdict(None, false, before, None), OriginalVerdict::OtherHolder, "{before:?}");
  }
  assert_eq!(original_verdict(None, false, &[LIGHTBEND], None), OriginalVerdict::ReadOrigin);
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
