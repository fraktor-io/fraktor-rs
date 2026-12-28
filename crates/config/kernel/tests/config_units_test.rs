// SPDX-License-Identifier: Apache-2.0

//! Conformance tests for HOCON duration and memory-size unit queries (#1010, Slice CFG-07).

use core::time::Duration;

use fraktor_config_kernel::{Config, ConfigError};
use fraktor_config_kernel_domain::units::{DurationUnit, MemorySize, MemoryUnit, UnitError};

// Upstream case: ConfigMemorySizeTest.scala::testEquals@v1.4.9
#[test]
fn config_memory_size_equals() {
  let (a, b) = (MemorySize::from_bytes(1024), MemorySize::from_bytes(2048));
  assert!(a == MemorySize::from_bytes(1024) && a != b && a < b);
}

// Upstream case: ConfigMemorySizeTest.scala::testToUnits@v1.4.9
#[test]
fn config_memory_size_to_units() {
  let size = MemorySize::from_bytes(2 * 1024 * 1024);
  for (u, expected) in [("B", 2_097_152), ("KiB", 2048), ("MiB", 2), ("kB", 2097), ("GB", 0)] {
    assert_eq!(size.to_unit(MemoryUnit::parse(u.as_bytes()).expect("unit")), expected);
  }
}

// Upstream case: ConfigMemorySizeTest.scala::testGetBytes@v1.4.9
#[test]
fn config_memory_size_get_bytes() {
  let fits = MemorySize::from_bytes(u128::from(u64::MAX));
  let over = MemorySize::from_bytes(u128::from(u64::MAX) + 1);
  assert_eq!((fits.to_bytes(), fits.to_bytes_u64()), (u128::from(u64::MAX), Ok(u64::MAX)));
  assert_eq!((over.to_bytes(), over.to_bytes_u64()), (1u128 << 64, Err(UnitError::Overflow)));
}

// Upstream case: ConfigTest.scala::test01Getting@v1.4.9
#[test]
fn config_getting_durations_and_sizes() {
  let cfg = Config::parse_str(
    "bare-ms=250, bare-frac=1.5, timeout=10ms, spaced=5 s, bare-b=4096, cache=64m, heap=1GiB, \
     durations=[10ms, 2s, 300], sizes=[1kB, 1KiB, 512], flag=true, empty=null",
  )
  .expect("parse config");
  for (k, ns) in
    [("bare-ms", 250_000_000), ("bare-frac", 1_500_000), ("timeout", 10_000_000), ("spaced", 5_000_000_000)]
  {
    assert_eq!(cfg.get_duration(k), Ok(Duration::from_nanos(ns)));
  }
  for (k, b) in [("bare-b", 4096), ("cache", 67_108_864), ("heap", 1_073_741_824)] {
    assert_eq!(cfg.get_bytes(k), Ok(b));
  }
  assert_eq!(cfg.get_memory_size("heap"), Ok(MemorySize::from_bytes(1_073_741_824)));
  assert_eq!(cfg.get_duration_list("durations"), Ok([10, 2000, 300].map(Duration::from_millis).to_vec()));
  assert_eq!(cfg.get_bytes_list("sizes"), Ok(vec![1000, 1024, 512]));
  assert_eq!(cfg.get_memory_size_list("sizes"), Ok([1000, 1024, 512].map(MemorySize::from_bytes).to_vec()));
  assert!(matches!(cfg.get_duration("flag"), Err(ConfigError::WrongType { .. })));
  assert!(matches!(cfg.get_bytes("flag"), Err(ConfigError::WrongType { .. })));
  assert!(matches!(cfg.get_duration("empty"), Err(ConfigError::Null { .. })));
  assert!(matches!(cfg.get_bytes("missing"), Err(ConfigError::Missing { .. })));
}

// Upstream case: UnitParserTest.scala::parseDuration@v1.4.9
#[test]
fn parse_duration() {
  for (units, ns) in [
    ("ns nano nanos nanosecond nanoseconds", 10),
    ("us micro micros microsecond microseconds", 10_000),
    ("ms milli millis millisecond milliseconds", 10_000_000),
    ("s second seconds", 10_000_000_000),
    ("m minute minutes", 600_000_000_000),
    ("h hour hours", 36_000_000_000_000),
    ("d day days", 864_000_000_000_000),
  ] {
    for u in units.split(' ') {
      assert_eq!(
        Config::parse_str(&format!("v = \"10{u}\"")).expect("p").get_duration("v"),
        Ok(Duration::from_nanos(ns))
      );
    }
  }
  let cfg = Config::parse_str("trunc=1.5ns, z=-0s, neg=-5s, nf=-1.5ns, up=10MS, bad=10sec, num=abcms").expect("p");
  assert_eq!((cfg.get_duration("trunc"), cfg.get_duration("z")), (Ok(Duration::from_nanos(1)), Ok(Duration::ZERO)));
  assert_eq!((cfg.get_duration_nanos("neg"), cfg.get_duration_nanos("nf")), (Ok(-5_000_000_000), Ok(-1)));
  for k in ["neg", "up", "bad", "num"] {
    assert!(matches!(cfg.get_duration(k), Err(ConfigError::BadValue { .. })));
  }
}

// Upstream case: UnitParserTest.scala::parseOneDayAsMilliseconds@v1.4.9
#[test]
fn parse_one_day_as_milliseconds() {
  let cfg = Config::parse_str("one-day = 1d").expect("parse one-day");
  for (u, v) in [(DurationUnit::Milliseconds, 86_400_000), (DurationUnit::Seconds, 86_400), (DurationUnit::Hours, 24)] {
    assert_eq!(cfg.get_duration_in("one-day", u), Ok(v));
  }
}

// Upstream case: UnitParserTest.scala::parseMemorySizeInBytes@v1.4.9
#[test]
fn parse_memory_size_in_bytes() {
  let cfg = Config::parse_str(
    "b=10b, B=10B, bytes=10bytes, kB=10kB, K=10K, KiB=10KiB, MB=2MB, MiB=2MiB, GB=3GB, GiB=3GiB, frac=0.5B, fkib=1.5KiB, neg=-10B, bad=10KB",
  )
  .expect("parse sizes");
  for pair in
    "b:10 B:10 bytes:10 kB:10000 K:10240 KiB:10240 MB:2000000 MiB:2097152 GB:3000000000 GiB:3221225472 frac:0 fkib:1536"
      .split(' ')
  {
    let (k, v) = pair.split_once(':').expect("pair");
    assert_eq!(cfg.get_bytes(k), Ok(v.parse().expect("u64")));
  }
  assert!(matches!(cfg.get_bytes("neg"), Err(ConfigError::BadValue { .. })));
  assert!(matches!(cfg.get_bytes("bad"), Err(ConfigError::BadValue { .. })));
}

// Upstream case: UnitParserTest.scala::parseHugeMemorySizes@v1.4.9
#[test]
fn parse_huge_memory_sizes() {
  let cfg = Config::parse_str("max=18446744073709551615B, over=16EiB, zb=1ZB, zib=1ZiB, yb=1YB, yib=1YiB").expect("p");
  assert_eq!(cfg.get_bytes("max"), Ok(u64::MAX));
  assert!(matches!(cfg.get_bytes("over"), Err(ConfigError::BadValue { .. })));
  assert!(matches!(cfg.get_bytes("yib"), Err(ConfigError::BadValue { .. })));
  assert_eq!(
    ["over", "zb", "zib", "yb", "yib"].map(|k| cfg.get_memory_size(k).expect("size").to_bytes()),
    [1u128 << 64, 1000u128.pow(7), 1024u128.pow(7), 1000u128.pow(8), 1024u128.pow(8)]
  );
}

#[test]
fn parse_decimal_handles_wide_mantissas_and_negative_exponents_without_truncation_corruption() {
  let cfg = Config::parse_str(
    r#"
    cr_neg_exp = "340282366920938463463374607431768211456e-39s"
    neg_cr_exp = "-340282366920938463463374607431768211456e-39s"
    pow10_39 = "1000000000000000000000000000000000000000e-39s"
    wide_neg_exp = "123456789012345678901234567890123456789012345e-40s"
    tiny_from_huge = "999999999999999999999999999999999999999999999e-100B"
    max_u128 = "3.40282366920938463463374607431768211455e38B"
    overflow_u128_by_1 = "3.40282366920938463463374607431768211456e38B"
    overflow_u128_kb = "3.40282366920938463463374607431768211456e35kB"
    yib_dropped_frac_adds_one = "2.000000000000000000000000000000000000009e14YiB"
    yib_near_u128_max = "281474976710655.9999999999999999999999999YiB"
    yib_overflow_u128 = "2.81474976710656e14YiB"
    yib_exact_one_byte = "0.00000000000000000000000082718061255302767487140869206996285356581211090087890625YiB"
    yib_just_under_one_byte = "0.00000000000000000000000082718061255302767487140869206996285356581211090087890624YiB"
    days_overflow_dropped_frac = "3.938453320844195178974243141571391336299e24d"
    i128_max_ns = "1.70141183460469231731687303715884105727e38ns"
    i128_max_plus_1_ns = "1.70141183460469231731687303715884105728e38ns"
    i128_min_ns = "-1.70141183460469231731687303715884105728e38ns"
    i128_min_minus_1_ns = "-1.70141183460469231731687303715884105729e38ns"
    extreme_neg_exp = "1e-1000000000000s"
    extreme_pos_exp = "1e1000000000000B"
    neg_zero_exp = "-0e1000000s"
    "#,
  )
  .expect("parse wide decimal cases");

  assert_eq!(cfg.get_duration("cr_neg_exp"), Ok(Duration::from_nanos(340_282_366)));
  assert_eq!(cfg.get_duration_nanos("neg_cr_exp"), Ok(-340_282_366));
  assert!(matches!(cfg.get_duration("neg_cr_exp"), Err(ConfigError::BadValue { .. })));
  assert_eq!(cfg.get_duration("pow10_39"), Ok(Duration::from_secs(1)));
  assert_eq!(cfg.get_duration("wide_neg_exp"), Ok(Duration::from_nanos(12_345_678_901_234)));
  assert_eq!(cfg.get_memory_size("tiny_from_huge"), Ok(MemorySize::from_bytes(0)));

  assert_eq!(cfg.get_memory_size("max_u128"), Ok(MemorySize::from_bytes(u128::MAX)));
  assert!(matches!(cfg.get_memory_size("overflow_u128_by_1"), Err(ConfigError::BadValue { .. })));
  assert!(matches!(cfg.get_memory_size("overflow_u128_kb"), Err(ConfigError::BadValue { .. })));

  let expected_yib = 200_000_000_000_000u128 * 1024u128.pow(8) + 1;
  assert_eq!(cfg.get_memory_size("yib_dropped_frac_adds_one"), Ok(MemorySize::from_bytes(expected_yib)));
  assert_eq!(cfg.get_memory_size("yib_near_u128_max"), Ok(MemorySize::from_bytes(u128::MAX)));
  assert!(matches!(cfg.get_memory_size("yib_overflow_u128"), Err(ConfigError::BadValue { .. })));
  assert_eq!(cfg.get_memory_size("yib_exact_one_byte"), Ok(MemorySize::from_bytes(1)));
  assert_eq!(cfg.get_memory_size("yib_just_under_one_byte"), Ok(MemorySize::from_bytes(0)));
  assert!(matches!(cfg.get_duration_nanos("days_overflow_dropped_frac"), Err(ConfigError::BadValue { .. })));

  assert_eq!(cfg.get_duration_nanos("i128_max_ns"), Ok(i128::MAX));
  assert!(matches!(cfg.get_duration_nanos("i128_max_plus_1_ns"), Err(ConfigError::BadValue { .. })));
  assert_eq!(cfg.get_duration_nanos("i128_min_ns"), Ok(i128::MIN));
  assert!(matches!(cfg.get_duration_nanos("i128_min_minus_1_ns"), Err(ConfigError::BadValue { .. })));

  assert_eq!(cfg.get_duration("extreme_neg_exp"), Ok(Duration::ZERO));
  assert!(matches!(cfg.get_memory_size("extreme_pos_exp"), Err(ConfigError::BadValue { .. })));
  assert_eq!(cfg.get_duration("neg_zero_exp"), Ok(Duration::ZERO));
}

#[test]
fn unquoted_integers_above_i64_max_preserve_exact_digits_in_unit_queries() {
  let cfg = Config::parse_str(
    r#"
    u_i64_plus1 = 9223372036854775808
    q_i64_plus1 = "9223372036854775808"
    u_i64_plus2 = 9223372036854775809
    q_i64_plus2 = "9223372036854775809"
    u_u64_max = 18446744073709551615
    q_u64_max = "18446744073709551615"
    u_u64_over = 18446744073709551616
    q_u64_over = "18446744073709551616"
    u_u128_max = 340282366920938463463374607431768211455
    q_u128_max = "340282366920938463463374607431768211455"
    u_u128_over = 340282366920938463463374607431768211456
    u_neg_below_i64 = -9223372036854775809
    u_list = [9223372036854775809, 18446744073709551615]
    u_mem_list = [18446744073709551615, 18446744073709551616, 340282366920938463463374607431768211455]
    "#,
  )
  .expect("parse unquoted big ints");

  for (unquoted, quoted, expected) in [
    ("u_i64_plus1", "q_i64_plus1", 9_223_372_036_854_775_808u64),
    ("u_i64_plus2", "q_i64_plus2", 9_223_372_036_854_775_809u64),
    ("u_u64_max", "q_u64_max", u64::MAX),
  ] {
    assert_eq!(cfg.get_bytes(unquoted), Ok(expected));
    assert_eq!(cfg.get_bytes(unquoted), cfg.get_bytes(quoted));
    assert_eq!(cfg.get_memory_size(unquoted), Ok(MemorySize::from_bytes(u128::from(expected))));
    assert_eq!(cfg.get_memory_size(unquoted), cfg.get_memory_size(quoted));
  }

  assert_eq!(cfg.get_bytes_list("u_list"), Ok(vec![9_223_372_036_854_775_809, u64::MAX]));
  assert_eq!(
    cfg.get_memory_size_list("u_mem_list"),
    Ok(vec![
      MemorySize::from_bytes(u128::from(u64::MAX)),
      MemorySize::from_bytes(u128::from(u64::MAX) + 1),
      MemorySize::from_bytes(u128::MAX),
    ])
  );

  for (unquoted, quoted, expected) in
    [("u_u64_over", "q_u64_over", u128::from(u64::MAX) + 1), ("u_u128_max", "q_u128_max", u128::MAX)]
  {
    assert!(matches!(cfg.get_bytes(unquoted), Err(ConfigError::BadValue { .. })));
    assert_eq!(cfg.get_memory_size(unquoted), Ok(MemorySize::from_bytes(expected)));
    assert_eq!(cfg.get_memory_size(unquoted), cfg.get_memory_size(quoted));
  }

  assert!(matches!(cfg.get_bytes("u_u128_over"), Err(ConfigError::BadValue { .. })));
  assert!(matches!(cfg.get_memory_size("u_u128_over"), Err(ConfigError::BadValue { .. })));

  assert!(matches!(cfg.get_bytes("u_neg_below_i64"), Err(ConfigError::BadValue { .. })));
  assert!(matches!(cfg.get_memory_size("u_neg_below_i64"), Err(ConfigError::BadValue { .. })));
  assert!(matches!(cfg.get_duration("u_neg_below_i64"), Err(ConfigError::BadValue { .. })));
  assert_eq!(cfg.get_duration_nanos("u_neg_below_i64"), Ok(-9_223_372_036_854_775_809_000_000i128));

  assert_eq!(cfg.get_duration("u_i64_plus2"), Ok(Duration::new(9_223_372_036_854_775, 809_000_000)));
  assert_eq!(cfg.get_duration("u_i64_plus2"), cfg.get_duration("q_i64_plus2"));
  assert_eq!(cfg.get_duration_in("u_i64_plus2", DurationUnit::Milliseconds), Ok(9_223_372_036_854_775_809));
  assert_eq!(cfg.get_duration_nanos("u_i64_plus2"), Ok(9_223_372_036_854_775_809_000_000i128));
}
