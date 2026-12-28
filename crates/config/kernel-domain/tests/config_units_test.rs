// SPDX-License-Identifier: Apache-2.0

//! Unit tests and negative controls for `fraktor-config-kernel-domain::units` (#1010).

use fraktor_config_kernel_domain::units::{DecimalQuantity, DurationUnit, MemorySize, MemoryUnit, UnitError};

#[test]
fn all_documented_duration_spellings_resolve_to_exact_nanoseconds() {
  let groups = [
    ("ms milli millis millisecond milliseconds", DurationUnit::Milliseconds, 1_000_000u128),
    ("ns nano nanos nanosecond nanoseconds", DurationUnit::Nanoseconds, 1),
    ("us micro micros microsecond microseconds", DurationUnit::Microseconds, 1_000),
    ("s second seconds", DurationUnit::Seconds, 1_000_000_000),
    ("m minute minutes", DurationUnit::Minutes, 60_000_000_000),
    ("h hour hours", DurationUnit::Hours, 3_600_000_000_000),
    ("d day days", DurationUnit::Days, 86_400_000_000_000),
  ];
  assert_eq!(DurationUnit::parse(b""), Ok(DurationUnit::Milliseconds));
  for (words, unit, nanos) in groups {
    assert_eq!(unit.nanos_per_unit(), nanos);
    for w in words.split(' ') {
      assert_eq!(DurationUnit::parse(w.as_bytes()), Ok(unit));
    }
  }
}

#[test]
fn duration_rejects_uppercase_and_unknown_spellings() {
  for w in "NS Ms MS S Seconds M H D sec min w µs".split(' ') {
    assert_eq!(DurationUnit::parse(w.as_bytes()), Err(UnitError::UnknownUnit));
  }
}

#[test]
fn all_documented_memory_spellings_resolve_to_exact_multipliers() {
  let bytes = MemoryUnit::new(true, 0).expect("bytes");
  assert_eq!((bytes.is_binary(), bytes.exponent(), bytes.bytes_per_unit()), (true, 0, 1));
  for w in ["", "B", "b", "byte", "bytes"] {
    assert_eq!(MemoryUnit::parse(w.as_bytes()), Ok(bytes));
  }
  let dec = "kB kilobyte kilobytes;MB megabyte megabytes;GB gigabyte gigabytes;TB terabyte terabytes;PB petabyte petabytes;EB exabyte exabytes;ZB zettabyte zettabytes;YB yottabyte yottabytes";
  let bin = "K k Ki KiB kibibyte kibibytes;M m Mi MiB mebibyte mebibytes;G g Gi GiB gibibyte gibibytes;T t Ti TiB tebibyte tebibytes;P p Pi PiB pebibyte pebibytes;E e Ei EiB exbibyte exbibytes;Z z Zi ZiB zebibyte zebibytes;Y y Yi YiB yobibyte yobibytes";
  for (idx, (d, b)) in dec.split(';').zip(bin.split(';')).enumerate() {
    let exp = (idx + 1) as u8;
    let (du, bu) = (MemoryUnit::new(false, exp).expect("dec"), MemoryUnit::new(true, exp).expect("bin"));
    assert_eq!(
      (du.bytes_per_unit(), bu.bytes_per_unit()),
      (1000u128.pow(u32::from(exp)), 1024u128.pow(u32::from(exp)))
    );
    for w in d.split(' ') {
      assert_eq!(MemoryUnit::parse(w.as_bytes()), Ok(du));
    }
    for w in b.split(' ') {
      assert_eq!(MemoryUnit::parse(w.as_bytes()), Ok(bu));
    }
  }
  assert_eq!(MemoryUnit::new(true, 9), Err(UnitError::UnknownUnit));
  for w in "kb KB kib KIB mB gb KiBs".split(' ') {
    assert_eq!(MemoryUnit::parse(w.as_bytes()), Err(UnitError::UnknownUnit));
  }
}

#[test]
fn memory_size_narrows_at_u64_max_boundary() {
  let max_ok = MemorySize::from_bytes(u128::from(u64::MAX));
  assert_eq!((max_ok.to_bytes(), max_ok.to_bytes_u64()), (u128::from(u64::MAX), Ok(u64::MAX)));
  let over = MemorySize::from_bytes(u128::from(u64::MAX) + 1);
  assert_eq!(
    (over.to_bytes_u64(), over.to_unit(MemoryUnit::parse(b"EiB").expect("EiB"))),
    (Err(UnitError::Overflow), 16)
  );
}

#[test]
fn decimal_quantity_converts_with_exact_truncation_and_overflow_checks() {
  assert_eq!(DecimalQuantity::new(false, 15, 1).to_unsigned_duration_nanos(DurationUnit::Nanoseconds), Ok(1));
  assert_eq!(DecimalQuantity::new(false, 5, 1).to_scaled_u128(1), Ok(0));
  assert_eq!(DecimalQuantity::new(false, 0, 25).to_scaled_u128(1024u128.pow(8)), Ok(0));
  assert_eq!(
    DecimalQuantity::new(true, 5, 0).to_unsigned_duration_nanos(DurationUnit::Seconds),
    Err(UnitError::NegativeValue)
  );
  assert_eq!(DecimalQuantity::new(false, 10u128.pow(30), 20).to_scaled_u128(1000u128.pow(5)), Ok(10u128.pow(25)));
  assert_eq!(DecimalQuantity::new(false, u128::MAX, 0).to_scaled_u128(2), Err(UnitError::Overflow));
}
