// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// `loc-badges` reads one tokei Rust report per step (#937). `segments` is the
// lexed path: "testkit" is a name containing `-testkit`, and "test_module" is
// `tests.rs` or a name ending in `_test.rs`, `_tests.rs`, `_spec.rs`, `_test` or `_tests`.
module loc_badges {
  type File = { path: str, segments: List[str], code: int }
  type Rounded = { whole: int, tenth: int, scale: str }

  pure val CATEGORIES = Set("product", "testkit", "test", "example", "bench", "tooling", "other")
  // `Total.code` also counts every non-Rust language.
  pure val OTHER_LANGUAGES = 4321

  pure val FILES: List[File] = [
    { path: "./crates/fraktor-actor/src/lib.rs", segments: ["crates", "other", "src", "other"], code: 600000 },
    { path: "./crates/fraktor-actor-kernel/src/kernel/tests/deadline.rs",
      segments: ["crates", "other", "src", "other", "tests", "other"], code: 40 },
    { path: "./crates/fraktor-stream-testkit/src/lib.rs", segments: ["crates", "testkit", "src", "other"], code: 500 },
    { path: "./crates/fraktor-actor-kernel/src/kernel/id_allocator_test.rs",
      segments: ["crates", "other", "src", "other", "test_module"], code: 30 },
    { path: "./crates/fraktor-actor-kernel/src/kernel/actor.rs",
      segments: ["crates", "other", "src", "other", "other"], code: 700000 },
    { path: "./crates/fraktor-actor-kernel/src/kernel/tests.rs",
      segments: ["crates", "other", "src", "other", "test_module"], code: 9 },
    { path: "./crates/fraktor-actor-kernel/src/kernel/tests/mbt_support_test/rejection_test.rs",
      segments: ["crates", "other", "src", "other", "tests", "test_module", "test_module"], code: 11 },
    { path: "./crates/fraktor-remote-kernel/src/codec_spec.rs",
      segments: ["crates", "other", "src", "test_module"], code: 13 },
    { path: "./crates/fraktor-actor/tests/ask.rs", segments: ["crates", "other", "tests", "other"], code: 300 },
    { path: "./crates/fraktor-actor/examples/ping.rs", segments: ["crates", "other", "examples", "other"], code: 20 },
    { path: "./crates/fraktor-actor/benches/mailbox.rs", segments: ["crates", "other", "benches", "other"], code: 17 },
    { path: "./examples/classic/src/main.rs", segments: ["examples", "other", "src", "other"], code: 70 },
    { path: "./benchmarks/actor/src/lib.rs", segments: ["benches", "other", "src", "other"], code: 80 },
    { path: "./tools/xtask/xtask/src/main.rs", segments: ["tools", "other", "other", "src", "other"], code: 90 },
    { path: "./crates/fraktor-actor/build.rs", segments: ["crates", "other", "other"], code: 5 },
    { path: "./fuzz/fuzz_targets/stream_inflate.rs", segments: ["other", "other", "other"], code: 6 },
    { path: "./crates/fraktor-actor-kernel/src/kernel/actor/actor_system/stage4b_tests.rs",
      segments: ["crates", "other", "src", "other", "other", "other", "test_module"], code: 805 },
    { path: "./crates/fraktor-actor-kernel/src/kernel/actor/actor_system/stage4b_tests/support.rs",
      segments: ["crates", "other", "src", "other", "other", "other", "test_module", "other"], code: 7 },
  ]

  pure def advance(scope: str, segment: str): str =
    if (scope == "root")
      if (segment == "crates") "crates"
      else if (segment == "examples") "example"
      else if (segment == "benches") "bench"
      else if (segment == "tools") "tooling"
      else "other"
    else if (scope == "crates") (if (segment == "testkit") "testkit" else "package")
    else if (scope == "package")
      if (segment == "src") "source"
      else if (segment == "tests") "test"
      else if (segment == "examples") "example"
      else if (segment == "benches") "bench"
      else "other"
    else if (scope == "source") (if (segment == "tests" or segment == "test_module") "test" else "source")
    else scope

  pure def classify(f: File): str = {
    val scope = f.segments.foldl("root", (s, g) => advance(s, g))
    if (scope == "source") "product"
    else if (Set("testkit", "test", "example", "bench", "tooling").contains(scope)) scope
    else "other"
  }

  // The globs of #937, stated without the automaton.
  pure def productGlob(f: File): bool = and {
    f.segments.length() >= 3,
    f.segments[0] == "crates",
    f.segments[1] != "testkit",
    f.segments[2] == "src",
    f.segments.indices().forall(i => i < 3 or (f.segments[i] != "tests" and f.segments[i] != "test_module")),
  }

  pure def rounded(n: int): Rounded =
    if (n < 1000) { whole: n, tenth: 0, scale: "one" }
    else if (n < 1000000) { whole: n / 1000, tenth: 0, scale: "thousand" }
    else { whole: n / 100000 / 10, tenth: n / 100000 % 10, scale: "million" }

  pure def shown(r: Rounded): int =
    if (r.scale == "one") r.whole
    else if (r.scale == "thousand") r.whole * 1000
    else r.whole * 1000000 + r.tenth * 100000

  // The path and code of every report read so far, in order.
  var seen: List[{ path: str, code: int }]
  var codes: str -> int
  var files: str -> int
  var badges: { total: Rounded, product: Rounded }

  pure def sumCode(l: List[File]): int = l.foldl(0, (s, f) => s + f.code)
  val read = seen.length()
  val rust = seen.foldl(0, (s, f) => s + f.code)
  val total = rust + OTHER_LANGUAGES
  val product = codes.get("product")

  action init = all {
    seen' = [],
    codes' = CATEGORIES.mapBy(_ => 0),
    files' = CATEGORIES.mapBy(_ => 0),
    badges' = { total: rounded(OTHER_LANGUAGES), product: rounded(0) },
  }

  action step = if (read < FILES.length()) {
    val f = FILES[read]
    val c = classify(f)
    val nextCodes = codes.set(c, codes.get(c) + f.code)
    all {
      seen' = seen.append({ path: f.path, code: f.code }),
      codes' = nextCodes,
      files' = files.set(c, files.get(c) + 1),
      badges' = { total: rounded(total + f.code), product: rounded(nextCodes.get("product")) },
    }
  } else all { seen' = seen, codes' = codes, files' = files, badges' = badges }

  val partition = and {
    CATEGORIES.fold(0, (s, c) => s + codes.get(c)) == rust,
    CATEGORIES.fold(0, (s, c) => s + files.get(c)) == read,
  }
  val productIsGlob = product == sumCode(FILES.slice(0, read).select(productGlob))
  val neverOverstates = and {
    badges == { total: rounded(total), product: rounded(product) },
    shown(badges.total) <= total,
    shown(badges.product) <= product,
    product < 1000 or product < shown(badges.product) + (if (product < 1000000) 1000 else 100000),
  }
  val safe = partition and productIsGlob and neverOverstates

  run everyFileTest = init.then(FILES.length().reps(_ => step)).expect(safe and read == FILES.length())
  run productCrossesAMillionTest = init.then(5.reps(_ => step))
    .expect(badges.product == { whole: 1, tenth: 3, scale: "million" } and codes.get("test") == 70)
}
