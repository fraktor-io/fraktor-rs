<!-- SPDX-License-Identifier: Apache-2.0 -->
# Config: Typesafe Config / HOCON Architecture

English | [日本語](config-hocon-architecture.ja.md)

> **Where the crates live.** The `fraktor-config-*` crates moved to [`fraktor-io/config-rs`](https://github.com/fraktor-io/config-rs) and come from crates.io since version 0.1.0. The paths under `crates/config/` and the `Config*` Lean targets, `config-*` replays, and `config_*` specs and fuzz targets that this page names are in that repository.

Tracking issue: #974 (milestone `Config: Typesafe Config / HOCON Core & Integration`).

This document is the Phase 0 design for a HOCON 1.0 configuration library inside fraktor-rs. It fixes the crate layout, the dependency direction, the data shapes, the formal-verification targets, and the fuzzing plan before Phase 1 code starts. The Phase 1 and Phase 2 pull-request sequence is tracked as sub-issues of #974, and the requirement IDs are in the forward-spec outline (`docs/design/config-forward-specs.md`).

## 1. Goal and reference behavior

Fraktor users on `std` targets get Apache Pekko style configuration files: `reference.conf` plus `application.conf`, environment overrides, `withFallback`, `${...}` substitutions, and duration and size units. Bare-metal `#![no_std]` users keep the typed setup structs (`ActorSystemSetup` and friends) as the primary contract, and pay nothing for configuration support they do not enable.

The reference behavior is the configuration library that Apache Pekko v2.0.0 itself uses. Pekko v2.0.0 declares `"com.typesafe" % "config" % "1.4.9"` in `project/Dependencies.scala:63`. The behavioral reference for `fraktor-config-*` is therefore Lightbend `config` v1.4.9 (Apache-2.0) as documented by its `HOCON.md` and `README.md` at tag `v1.4.9`, and as exercised by its test suite at the same tag.

The implementation is independent, idiomatic Rust. No code under `config/src/main` of Lightbend `config` is read or translated. Behavior that the Java library delegates to the JDK (number parsing, Unicode letter classes, environment access) is specified from `HOCON.md` and the Rust standard library only. Section 11 records the approved policy amendment.

## 2. Crate architecture

Five crates form one self-contained family. Each crate enters the workspace in the first pull request that puts real code in it. No crate is added as an empty scaffold.

| Crate | `no_std` | Allocation | Role | Verification |
|---|---|---|---|---|
| `fraktor-config-domain` | `#![no_std]` | none (zero-alloc) | Pure value objects and judgments: character classes, path-expression shape, literal decisions (number shape, escapes, keyword prefixes, separators, quoting), concatenation kinds, parse and expansion budgets, duration and memory-size unit arithmetic, merge decisions, visit stacks for cycle detection, `CONFIG_FORCE_` key mangling, include path policy and include budgets | Aeneas extraction and Lean 4 proofs for every source file |
| `fraktor-config-port` | `#![no_std]` | `alloc` | Sans-IO ports: `EnvProvider`, `IncludeResolver`, `ConfigSource`, and the port error model | Contract tests through in-memory implementations |
| `fraktor-config-kernel` | `#![no_std]` | `alloc` | HOCON 1.0 tokenizer and parser, value tree, object merging, lazy substitution resolver, `with_fallback`, `resolve`, include processing over the port, query API, rendering | Quint specs with 1:1 runtime MBT, conformance tests, fuzz targets |
| `fraktor-config-adaptor-std` | `std` | `std` | Sandboxed `file(...)` include resolver over `std::fs`, `std::env` provider | Quint spec with 1:1 io-adaptor MBT on real temporary directories |
| `fraktor-config` | `std` by default, `no_std` with `default-features = false` | `alloc` / `std` | User entry point: `ConfigFactory` (load layering, `reference.conf` and `application.conf` loading, reference registration, `CONFIG_FORCE_` opt-in) | Quint spec with 1:1 io-adaptor MBT |

Issue #974 decision 1 lists `ConfigFactory::load()`, the `reference.conf` and `application.conf` loader, and the `CONFIG_FORCE_*` overrides under `fraktor-config-adaptor-std`. This design keeps the std I/O (file reads, `std::env`) in the adaptor and moves the layering logic into the facade. The adaptor then depends on the port alone, as every other adaptor in the repository does, and the facade owns real code instead of re-exports, which `module-wiring` forbids. OD-16 records this approved deviation.

### 2.1 Dependency direction

```text
fraktor-config-domain   (no dependencies of any kind)
fraktor-config-port     (no dependencies of any kind)
        ^         ^
        |         |
fraktor-config-kernel --> fraktor-config-domain, fraktor-config-port
fraktor-config-adaptor-std --> fraktor-config-port
fraktor-config --> fraktor-config-kernel, fraktor-config-port,
                   fraktor-config-domain (optional, feature "std"),
                   fraktor-config-adaptor-std (optional, feature "std")
```

The port does not depend on the domain. This follows the existing ports (`fraktor-actor-port`, `fraktor-stream-port`, `fraktor-remote-port`), which declare no dependencies. The port speaks in `&str`, owned `String`, and its own error enums. The kernel validates every include request with the domain policy before it calls the port. The adaptor re-validates the canonical file-system path, because only the adaptor can see symbolic links.

The adaptor depends on the port alone, as `fraktor-actor-adaptor-std` and `fraktor-stream-adaptor-std` do.

### 2.2 Bidirectional decoupling

Two rules make the family extractable into a standalone repository without edits.

1. **Outbound.** No `fraktor-config-*` crate and no `fraktor-config` crate depends on any crate outside the family. That covers every `fraktor-actor-*`, `fraktor-stream-*`, `fraktor-remote-*`, `fraktor-persistence-*`, and testkit crate, in every dependency kind (normal, build, dev). The family declares no external crate either, in any kind, so the extraction carries no third-party license review.
2. **Inbound.** No Fraktor kernel, domain, or port crate (`fraktor-*-kernel`, `fraktor-*-domain`, `fraktor-*-port`) depends on any config crate. In Phase 2, only the facade crates (`fraktor-actor`, `fraktor-actor-typed`, `fraktor-stream`, `fraktor-stream-typed`, `fraktor-remote`, `fraktor-persistence`, and with #884 `fraktor-cluster`, `fraktor-distributed-data`, `fraktor-cluster-sharding`) may depend on `fraktor-config-kernel` and `fraktor-config`, and only as optional dependencies behind their `config` feature.
   - **First approved exception (2026-12-27, #3101).** `fraktor-remote-kernel` may declare a normal dependency on `fraktor-config-kernel`. Pekko's remote serializer turns the bytes of a `Config` that arrives in a message into a `Config` with the HOCON parser (`MiscMessageSerializer.scala:553-556`), so the remote kernel needs the parser itself.
   - **Second approved exception (2026-12-27, #884).** `fraktor-cluster-kernel` may do the same. Cluster nodes send each other parts of their `Config` when one joins (`cluster/protobuf/ClusterMessageSerializer.scala:267-281`), and a checker written by the user compares two `Config` values (`JoinConfigCompatChecker.scala:40`).
   - **Limits.** The exceptions cover these two edges. A build or dev dependency, a dependency on any other config crate, and a dependency of any other kernel, domain, or port crate are still rejected. The outbound rule is unchanged, so the family stays extractable.

Both rules are enforced mechanically by a new `xtask` check (section 9.1), not by review.

### 2.3 Facade rules

`tools/syn-check` `module-wiring` forbids re-exports across crates. The `fraktor-config` facade therefore owns real code and does not re-export kernel types. Users name `fraktor_config_kernel::Config` directly and call `fraktor_config::ConfigFactory` to load it. This matches `fraktor-actor`, which holds the std wiring (`adaptor` module and execution host) and does not re-export the kernel.

## 3. `fraktor-config-domain`

### 3.1 Constraints

- `#![no_std]`, no `alloc`, no dependencies of any kind. `scripts/check_domain_lean_coverage.py` picks the crate up through its `crates/*-domain` glob.
- Every non-wiring source file is listed by exact path in the `rust_paths` of one `tools/lean/targets/<Name>.json` whose `Proofs.lean` states at least one theorem. No `sorry`, `sorryAx`, `admit`, or `axiom`. No new `omega`; proofs use `scalar_tac`, `agrind`, `decide`, `simp`, or explicit lemmas.
- Shapes Aeneas extracts today: integer scalars including `u128` (precedent `RoundUp`, `RemoteDomain`, `RestartHistory`), `&[u8]` and `&mut [u8]` slices (precedent `StreamDomain`, `RemoteDomain`), fixed-size arrays, enums, plain structs, and `while` loops under `-loops-to-rec`. Avoid closures that capture, iterator adapters, trait objects, `&str` methods, and floating point. Text enters the domain as `&[u8]`.

Several Lean targets share one `crate_dir`, as the `StreamStage5`, `StreamStage6`, `StreamStage8`, and `StreamStage9` targets do. Each Phase 1 slice adds its own target file, so no two slices edit the same target JSON.

### 3.2 Module layout

Cohesion limits from `tools/syn-check` `package-cohesion` apply from day one: at most 20 direct leaves per directory and at most 5 leaves sharing a filename prefix. No new `cohesion.lock` entry is allowed, because the checker rejects new or raised locks.

```text
crates/config/domain/src/
  lib.rs
  text/        char_class.rs, path_expr.rs, path_error.rs, segment_span.rs, nesting_budget.rs
  literal/     number_shape.rs, escape_decoding.rs, keyword_prefix.rs, unquoted_rule.rs,
               field_separator.rs, bool_word.rs, quote_decision.rs, number_rendering.rs, render_key.rs,
               copy_text.rs, text_place.rs
  concat/      concat_decision.rs, concat_kind.rs, index_key.rs
  units/       duration_unit.rs, memory_unit.rs, memory_size.rs, decimal_quantity.rs, unit_error.rs,
               unit_suffix.rs
  merge/       merge_decision.rs, value_kind.rs
  resolve/     visit_stack.rs, visit_error.rs, resolve_verdict.rs, field_outcome.rs, cycle_verdict.rs,
               cycle_cut.rs, expansion_budget.rs, expansion_error.rs, stack_window.rs, stack_scope.rs,
               stack_exhaustion.rs, around_layer.rs, lookup_visibility.rs, lookup_place.rs, lookup_step.rs,
               path_walk.rs, reference_chain.rs, object_carriers.rs, copy_form.rs, named_field.rs
    cycle/     cycle_end.rs, reference_visits.rs
    omission/  value_shape.rs
  env/         force_key_mangling.rs, mangle_error.rs, list_index_probe.rs, omission_memory.rs, known_omission.rs
  include/     include_budget.rs, include_path_policy.rs, path_verdict.rs, include_error.rs,
               include_finding.rs, include_format.rs, target_base.rs, url_rule.rs, url_verdict.rs,
               authority_rule.rs, byte_scan.rs, char_scan.rs, ipv6_rule.rs
```

The largest directory holds 20 leaves (`resolve/`), and no prefix repeats more than 5 times (`include_`).

### 3.3 Value objects and proof targets

| Type | Responsibility | Lean target | Key theorems (full list in the forward-spec outline) |
|---|---|---|---|
| `CharClass` | Classifies a code point as HOCON whitespace, newline (0x0A only), forbidden-in-unquoted (`$ " { } [ ] : = , + # \` ^ ? ! @ * & \\`), or ordinary. Whitespace is exactly what `HOCON.md` "Whitespace" lists: Unicode `Zs`, `Zl`, and `Zp` (including 0x00A0, 0x2007, and 0x202F), the byte-order mark 0xFEFF, 0x09 to 0x0D, and 0x1C to 0x1F. The Unicode members are a fixed table, because `core` has no general-category API. | `ConfigPath` | Forbidden characters never start or continue unquoted text. Classification is total and disjoint. |
| `PathExpr` | Scans a path expression over `&[u8]` without allocating. Returns segment spans into the input. Quoted segments keep dots. Rejects empty segments, leading or trailing dots, and paths deeper than `MAX_PATH_DEPTH` | `ConfigPath` | Spans are ordered, disjoint, and inside the input. Segment count is at most dots plus one and at most `MAX_PATH_DEPTH`. A dot inside quotes is never a separator. |
| `NumberShape` | Scans the JSON number grammar over `&[u8]` and reports integer, decimal, or no number, with the consumed length. The tokenizer takes the longest run of number characters after a leading digit or `-`. A run that is not a JSON number is string text, as in `1.0.0` or `-verbose`, and is an error when it contains `+` | `ConfigLiteral` | Leading zeros and a bare `.` are rejected. The consumed length never exceeds the input. |
| `EscapeDecoding` | Decodes the JSON escapes of a quoted string, including `\\uXXXX` and surrogate pairs | `ConfigLiteral` | A lone surrogate is rejected. A pair combines to one scalar value. |
| `KeywordPrefix`, `UnquotedRule` | Recognizes `true`, `false`, and `null` only at the start of a token, and stops unquoted text at a forbidden character or `//` (`HOCON.md` "Unquoted strings") | `ConfigLiteral` | `truefoo` is `true` then `foo`. `footrue` stays one string. `//` always ends unquoted text. |
| `FieldSeparator`, `BoolWord`, `QuoteDecision` | Newline as an implied comma and `{` as an implied separator; the boolean words `true`, `yes`, `on`, `false`, `no`, `off`; whether a key or string must be quoted when rendered | `ConfigLiteral` | The decisions are total. A string rendered without quotes scans back as the same single token. |
| `CopyText`, `TextPlace` | The text of a value that a partial resolution copied from another field: its own text, or a reference to that field. A merge has its key once for each layer where nothing else can stand below them | `ConfigLiteral` | The layers are written exactly where they mean the same as the merged value. The text of a copy means what the value means in its field. |
| `ConcatKind`, `ConcatDecision` | The result kind of value concatenation: strings join with the whitespace between them kept, lists append, objects merge, an object with index keys counts as a list next to a list, any other mix is an error (`HOCON.md` "Value concatenation") | `ConfigConcat` | Mixed kinds are rejected. Whitespace survives only between strings. |
| `IndexKey` | Decides whether an object key is a non-negative integer index and orders such keys numerically, for numerically indexed objects read as lists | `ConfigConcat` | Only non-negative integers qualify. Order is numeric, not lexical. |
| `NestingBudget` | Bounds parser nesting depth, document bytes, and token count. `enter`, `leave`, and `consume` return `Err` at the bound instead of recursing | `ConfigPath` | Depth never exceeds the maximum. `enter` then `leave` restores the state. Consumption is monotone. |
| `DurationUnit` | Case-sensitive lookup of `ns`, `nano`, `nanos`, `nanosecond`, `nanoseconds`, and the `us`, `ms`, `s`, `m`, `h`, `d` families exactly as `HOCON.md` "Duration format" lists them. Bare numbers default to milliseconds | `ConfigUnits` | Lookup is injective on the documented spellings and rejects all others, including uppercase. |
| `MemorySize` | A byte count as `u128` with the checked narrowing to `u64` that `get_bytes` needs | `ConfigUnits` | Narrowing fails exactly above `u64::MAX`. |
| `MemoryUnit` | Lookup of `B`, `b`, `byte`, `bytes`, the power-of-ten family (`kB`, `MB`, ... `YB`), and the power-of-two family (`K`, `k`, `Ki`, `KiB`, ... `Y`, `YiB`) as `HOCON.md` "Size in bytes format" lists them. Bare numbers default to bytes | `ConfigUnits` | `K` is 1024 and `kB` is 1000. The multiplier is a power of 1024 or 1000 respectively. |
| `DecimalQuantity` | An exact decimal: unsigned integer mantissa, decimal scale, and sign. Converts to nanoseconds or bytes with checked `u128` arithmetic and truncation toward zero. No floating point | `ConfigUnits` | Integer inputs convert exactly. A fractional result is within one unit of the exact value and truncates toward zero. Overflow is `Err` exactly when the exact value exceeds the target range. Zero in any unit is zero. |
| `ValueKind`, `MergeDecision` | The `withFallback` decision table on value kinds: object over object merges, a non-object hides its fallback, an unresolved winner becomes a delayed merge, an absent winner takes the fallback | `ConfigMerge` | The table is total. Fallback chaining is associative on kinds. A resolved non-object is idempotent under any fallback. |
| `FallbackRule`, `OperandJoin` | Decide whether an object merges with what stands below it, also after a lookup has copied it, and when operands with waiting references become one object | `ConfigMerge` | A copy merges with nothing below exactly when its object has replaced a value. A concatenation is kept only when its text loses no replaced value, or when an operand is no object yet or leads back to the field. |
| `VisitStack` | A fixed-capacity stack of node identifiers. `push` returns `Cycle` when the node is already on the stack and `DepthExceeded` at capacity. Used for substitution cycles and include cycles | `ConfigResolve` | `push` rejects exactly when the node is a member. Depth stays within capacity. `pop` after `push` restores the stack. |
| `ResolveVerdict` | Decides the outcome of a lookup: found, optional-missing (field or array element removed), required-missing (error), environment fallback | `ConfigResolve` | Optional-missing never produces an error. Required-missing never produces a value. |
| `ReferenceChain`, `LookupVisibility` | Decide which active merge layers a reference looks back from. An object starts a new chain, and so does a list that a reference led to. The list of `a = ${?a} [b]` looks back with its field | `ConfigResolve` | Nothing inside a referenced list or an object looks back past it, however deep the lists are nested. The own list of a field sees the layer of that field. |
| `PathWalk` | Decides which merge layers the lookup of a path leaves behind when it goes on into a child. A reference there belongs to another field and does not look back from them | `ConfigResolve` | A walk leaves behind exactly the layers that it added before it entered a child. The layers from before the walk are seen as without it. |
| `ObjectCarriers` | Decides which merge layers an object is the value of. With `a = ${b}`, the entry `b.l` is the value of the field `a.l` as well, so `${a.l}` in it looks back from there | `ConfigResolve` | An entry looks back from the layers that were added between the last two lists or objects on the way to it. On one way, a layer carries the entries of one object only. |
| `StackExhaustion` | Names the merge stack that a self-reference has read to its end. `a = ${a}` reads all layers of `a` below it, so a lookup adds none of them again. What another field takes from such a stack is whole | `ConfigResolve` | A merge stops at the self-reference of its own field, whatever stands below. Every other merge stack on the way, and every concatenation, reads all its values. What another field takes from a stack that was active before the lookup is complete, and no stack of the lookup ends at that mark. |
| `LookupPlace`, `LookupStep` | The order in which the path of an included substitution is looked up: beside the `include` statement, from the root, and in the environment. A value ends the lookup, and so does a cycle beside the statement (`HOCON.md:1008-1049`) | `ConfigResolve` | For every configuration, environment, place, and path, the lookup reads the first of the three that has a value, and it ends for every number of keys. |
| `CopyForm`, `NamedField` | The form in which a lookup hands on what it found behind a reference: the value itself, a reference to its field, or the value together with its field. A definition of the looked up field itself never goes on as it is | `ConfigResolve` | Every reader has the value as it is in the field that it is written in. A field without a value is left out and does not fail. |
| `BackReference` | Decide how a reference ends that leads back to an object or a concatenation that is being resolved | `ConfigResolve` | A reference closes a cycle exactly when a field at its target or inside it is being resolved and nothing is left to look back to. An optional one is missing then, and a required one fails. |
| `CopiedEntry` | Decide whether a lookup hands a reference on together with the entry that it was found in, and whether an entry that a copy of its object leads back to refers to itself | `ConfigResolve` | An entry refers to itself exactly when a reference was followed since its visit began, the current layer belongs to another field, and nothing is left to look back to. |
| `CopiedReading` | Decide how a copy that a partial resolution leaves behind answers for the reference that read it, in a second pass and in the text | `ConfigResolve` | A copy answers as the last reference that has read its value: it is left out of a cycle exactly for `${?path}`, and a missing value is an error exactly for `${path}`. |
| `ReferenceVisits`, `CycleEnd` | Decide whether a field that is reached once more closes a cycle, and what the reference that closes it gives | `ConfigResolve` | A cycle has a reference on it. Only a required reference in a full resolve fails, and only when its target is no value that a lookup has read to its end. |
| `StackScope`, `AroundLayer` | What a layer around a field adds to the bottom of its merge stack | `ConfigResolve` | A copied value reads its own merge stack alone. A lookup that has found something below the reference adds no layer from before it, so no layer is read twice. |
| `WholeReading` | Decide what a path finds that leads through a concatenation that is being resolved already | `ConfigResolve` | The path closes a cycle exactly when some layer is being resolved already and no layer below the last such concatenation has a value for it. A value above that concatenation does not count. |
| `StackWindow` | For a self-referential field, selects the slice of the merge stack strictly below the current definition | `ConfigResolve` | The window never contains the current index, so a self-reference cannot be its own cycle. |
| `ExpansionBudget` | Bounds total resolved bytes and resolution steps, so substitution fan-out (`a = ${b}${b}`, `b = ${c}${c}`, ...) fails with an error instead of exhausting memory | `ConfigResolve` | Accumulated bytes and steps never exceed their maxima. Exhaustion is sticky. |
| `ForceKeyMangling` | Maps an environment name with the `CONFIG_FORCE_` prefix to a config path into a caller buffer. `___` becomes `_`, `__` becomes `-`, `_` becomes `.`, each run translated as a whole. A run of four or more is an error, as the upstream test expects (`README.md` "Optional system or env variable overrides", `ConfigTest.testEnvVariablesNameMangling`) | `ConfigEnv` | Names without the prefix produce nothing. Output length is at most input length. The three run rules hold. |
| `ListIndexProbe` | Drives the `${NAME[]}` probe of `NAME_0`, `NAME_1`, ... and stops at the first missing index (`HOCON.md` "List values from environment variables") | `ConfigEnv` | The probe stops at the first gap. The collected count equals the gap index. |
| `OmissionMemory`, `KnownOmission` | Decide which references share the omission of a nested field, and how long a remembered omission holds (#3527, observed on the published config 1.4.9 jar) | `ConfigEnv` | A reference shares its omissions unless it is an operand of a merge layer or such an operand leads to it. The first reader that shares settles the path. |
| `IncludePathPolicy`, `PathVerdict` | Lexical policy for `include file(...)` targets: rejects absolute paths and paths whose `..` segments climb above the base root, unless the caller opts in. The verdict is the same on every platform: a leading slash, backslash, or drive (`C:`) makes a path absolute, and `..` may not climb above the root whether a backslash separates names or not. An empty path and a path with a NUL byte are invalid under every policy | `ConfigInclude` | An accepted path never normalizes above the root. Absolute paths are rejected by default. With the opt-in, every syntactically valid path is accepted. |
| `TargetBase` | Where the name in an `include` statement starts: at the includer for a relative name, at the base root in `file(...)`, and nowhere for an invalid name. An absolute name is left as it is (`HOCON.md:1148-1182`) | `ConfigInclude` | Only a valid relative name outside `file(...)` has another target for another includer. |
| `IncludeFormat` | Chooses formats for a file include (`HOCON.md:1080-1101`) | `ConfigInclude` | A lowercase `.json` or `.conf` suffix selects that format alone. Every other name selects JSON followed by HOCON. |
| `FileSelection` | Selects files and parsers for `ConfigFactory` | `ConfigInclude` | An explicit syntax chooses the parser for an exact name and limits a basename to one extension. Without it, a basename loads JSON then HOCON. |
| `IncludeFinding` | What a statement stands for once its target was looked for: the documents, an empty object, or an error (`HOCON.md:1051-1072`) | `ConfigInclude` | The load fails exactly when a required target has no document, and nothing that was found is left out. |
| `IncludeBudget` | Bounds include depth and total included bytes | `ConfigInclude` | Depth and bytes never exceed their maxima. Entering then leaving restores depth. |
| `UrlRule`, `UrlVerdict` | Decides whether the text of `include url(...)` is a URL to `java.net.URL`: known protocol, single archive of `jar:`, fragment left out, well-formed user information, host characters, IPv6 address with its zone between brackets, and port, and more than white space after `mailto:` | `ConfigInclude` | Total for every byte string. The verdict equals a specification on lists. |

## 4. `fraktor-config-port`

The port carries no logic. It declares how the kernel reaches the outside world.

```rust
pub trait EnvProvider {
  /// Returns the variable's value, `Ok(None)` when it is unset. An empty string is a value.
  fn get(&self, name: &str) -> Result<Option<String>, EnvError>;
  /// Lists names with the given prefix, for `CONFIG_FORCE_` overrides.
  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError>;
}

pub trait IncludeResolver {
  /// Resolves an include request the kernel has already validated lexically.
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError>;
}

pub struct IncludeRequest { /* includer origin, target path below the base root, kind, required flag, ordered formats */ }
pub enum IncludeOutcome { Found(Vec<ConfigSource>), Missing }
pub struct ConfigSource { /* origin description, syntax (Conf | Json), text: String */ }
```

`EnvError` and `IncludeError` keep I/O failures apart from absence. `HOCON.md` "Include semantics: missing files and required files" leaves which I/O errors are ignorable to the implementation. The rule here: only `Missing` is ignorable. Every other failure is an error, even for a non-required include.

- `Found` holds several documents, because `include "x"` without an extension stands for `x.json` and then `x.conf` (§7). An empty list counts as `Missing`.
- The kernel passes the result of `IncludeFormat::probes` through `IncludeRequest::formats`. The adaptor reads an exact name as given. For a basename it appends each extension in the requested order.
- `IncludeRequest::target` is the path that the policy judged. For the heuristic form, the kernel puts the directory of the includer before the name. A target in `file(...)` is always relative to the base root, because `HOCON.md` says that such items are not relative to the including file.
- A `Json` source has the rules that `ConfigSyntax.JSON` of the published 1.4.9 jar has at run time. It refuses comments, unquoted text, substitutions, `include` statements, `=`, missing or extra commas, and a repeated key. It is not a strict RFC 8259 parser: triple-quoted text, the numbers `007`, `-01`, `1.`, and `-.5`, and the whitespace of HOCON are accepted, as the jar accepts them (#3637, #3640).

## 5. `fraktor-config-kernel`

### 5.1 Data shape

The value tree is a tagged union with origins on every node.

```rust
pub enum ConfigValue {
  Null(Origin),
  Bool(bool, Origin),
  Int(i64, Origin),
  Double(f64, Origin),
  String(String, Origin),
  List(Vec<ConfigValue>, Origin),
  Object(ConfigObject),                // BTreeMap<String, ConfigValue> + Origin; deterministic order
  Unresolved(Unresolved),
}

pub enum Unresolved {
  Substitution { path: ConfigPath, include_keys: usize, optional: bool, list_suffix: bool, origin: Origin },
  Concatenation(Vec<ConfigValue>, Origin),
  DelayedMerge(Vec<ConfigValue>, Origin),   // merge stack, first element wins
  Copied { field: ConfigPath, value: Box<ConfigValue> },   // evaluated in the field that it is written in
}

pub struct Config { root: ConfigObject }   // the query surface
```

`Origin` holds a shared description (`Arc<str>`, from `alloc::sync`) and a line number. `alloc::sync::Arc` needs pointer-width atomic compare-and-swap. `thumbv7em-none-eabihf` has it. Targets without it are unsupported in Phase 1, because the family cannot take `portable-atomic` without breaking its zero-dependency rule. The `cfg-std-forbid` rule's `alloc::sync` ban applies to `src/kernel.rs` and `src/kernel/**` paths, which this crate's layout does not use. The domain's zero-alloc spans become owned `ConfigPath(Vec<String>)` at the kernel boundary.

One `Config` type serves both resolved and unresolved trees. A getter fails with `ConfigError::NotResolved` only when the requested path touches an unresolved node. This keeps the upstream property that values not involving substitutions can be read before `resolve()` (`PublicApiTest.canUseSomeValuesWithoutResolving`). A typestate split (`Config<Unresolved>` and `Config<Resolved>`) was considered and rejected in section 12.

### 5.2 Parsing

- The tokenizer works on `&str` and classifies with `CharClass`. It tracks line numbers for origins and errors.
- The parser is iterative over an explicit stack bounded by `NestingBudget`. It never recurses per nesting level, so deep input fails with `ConfigError::Parse` and cannot overflow the call stack.
- Supported syntax (all from `HOCON.md` "Syntax"): JSON superset, `#` and `//` comments, omitted root braces, `:` and `=` separators, a separator omitted before `{`, optional commas and newline separation, whitespace rules, duplicate-key object merging, unquoted strings, triple-quoted strings, string, array, and object value concatenation, path expressions and paths as keys, `${path}` and `${?path}` substitutions, the `+=` separator, and `include` directives.
- Includes are parsed into directives and processed through `IncludeResolver`. The kernel never touches a file system. `Config::parse_source` takes the root document, the resolver, and `IncludeOptions`, which hold the path policy, the maximum include depth (50 by default, as upstream), and the maximum number of included bytes. All documents of one load share the parse budget, so the number of includes is bounded as well.

### 5.3 Merging and resolution

- `with_fallback` follows `MergeDecision`. Unresolved winners produce `DelayedMerge`, so a later `resolve()` sees the whole stack (`HOCON.md` "Duplicate keys and object merging", "Config object merging and file merging").
- `resolve(options)` is lazy and memoized per node. It keeps a `VisitStack` of nodes in progress and an `ExpansionBudget`.
- A self-referential field (`path = ${path}":/bin"`) is resolved against `StackWindow`, the part of the merge stack below its own definition. `a += b` desugars to `a = ${?a} [b]` (`HOCON.md` "Self-Referential Substitutions", "The `+=` field separator"). `ReferenceChain` starts anew in an object and in a referenced list, so what is inside reads final values, and a reference back to the field is a cycle. `PathWalk` does the same for a path: `${a.k.z}` reads the final value of what `a.k` refers to, and only the field that is being evaluated still looks back on the way. An entry of a referenced object is evaluated as if it stood in the referring field: `a = ${b}` with `b.l` means `a.l = ${b.l}`. `ObjectCarriers` finds the layers of that field, so an entry reads what stands below it once. A lookup such as `${b.x}` with `b = ${a}` and `a = ${a}` goes through a self-reference. `StackExhaustion` ends the merge of `a` there, and `b.x` still gets the lower layers of `b`. With `a = ${c}`, a lookup of `a.x` copies the append `c.x.z += 6` out of its field, but its reference means `c.x.z`. `CopyForm` keeps the field with such a value (`Unresolved::Copied`), and `StackScope` keeps the layers of the reader away from it, so the append adds its element once. With `b = ${b}` above an append, the lookup finds a definition of `b.x` itself (`NamedField::Itself`) and hands on a reference to the field, so the append is evaluated in one place. A reference to a value that the lookup has read to its end (`StackExhaustion::completes`) becomes a merge stack of its own, and does not read the layers of the field that it is copied to. A partial resolve can leave an entry with the path of its field inside that field. `ReferenceVisits` tells it from a cycle.
- A concatenation has a value only as a whole. A path that leads through `b = {y = 1} ${?a}`, such as `${?b.x}`, resolves all of `b` before it goes on, and the value is kept. The same holds for a concatenation below the layer that has the value. If `${?b.x}` stands in `a`, `${?a}` leads back to the object around it. An optional reference is missing then, and a required one is an error that no optional reference further out takes back (`BackReference`). A path that meets a concatenation that is being resolved already forgets what stands above it, goes on with the layers below, and closes a cycle when they have nothing for it (`WholeReading`). So the field that is resolved first decides which of the two references is missing. Without a concatenation on the way, a path merges to the one entry that it names. When that entry is an object around the reader, as `${?c.y}` with `c = ${a}` inside `a.y`, the path itself closes the cycle, and not the `${a}` that it leads through (#3668).
- A substitution missing from the tree falls back to the environment through `EnvProvider` when `ResolveOptions::use_env_fallback` is set. A value present in the tree, including `null`, blocks the fallback (`HOCON.md` "Substitution fallback to environment variables").
- A nested field that comes to nothing hides its variable until the object around it is resolved, because the resolved object no longer has the field. The first reader of the path settles the answer for the later ones. A reference that is an operand of a merge layer, and all that it leads to, neither settles the path nor obeys it, but a list or an object written in the layer does. An object that replaced another value never hides a variable that way, and a top-level field always does (#3527, observed on the published config 1.4.9 jar).
- `ResolveOptions::allow_unresolved` leaves unresolvable substitutions in place instead of failing.
- A substitution in an included document is relative to the include location, as `HOCON.md` "Include semantics: substitution" requires. The parser puts the path of the object with the `include` statement before the path of the substitution and counts these keys in `include_keys`. The resolver looks up the whole path first and the path without these keys second, both from the root. The environment comes last and is asked for the name in the document. A substitution that is part of a cycle at the first place does not go on to the second one, as observed on the published 1.4.9 jar. A lookup that looks back in a field and finds nothing below is an answer for the evaluation of that field only, even when it goes on to the second place (`CycleCut`). So `x = ${?y}, x = { k = 1 }, y = ${?x}` gives both fields the object, inside an include as well, while the required form `y = ${x}` is unresolved there, as on the jar.

### 5.4 Query API

Getters take a path expression and return `Result<_, ConfigError>`.

| Getter | Returns | Upstream analogue |
|---|---|---|
| `has_path`, `get_is_null` | `bool` | `hasPath`, `getIsNull` |
| `get_string` | `String` (numbers and booleans convert) | `getString` |
| `get_bool` | `bool` (`true`, `yes`, `on`, `false`, `no`, `off` from strings) | `getBoolean` |
| `get_int`, `get_long` | `i32`, `i64` with range checks | `getInt`, `getLong` |
| `get_double` | `f64` | `getDouble` |
| `get_duration` | `core::time::Duration` | `getDuration` |
| `get_duration_in` | `u64` count of a `DurationUnit` | `getDuration(path, TimeUnit)` |
| `get_bytes` | `u64` | `getBytes` |
| `get_memory_size` | `MemorySize` (`u128` bytes) | `getMemorySize` |
| `get_config`, `get_object` | `Config`, `ConfigObject` | `getConfig`, `getObject` |
| `get_value` | `ConfigValue` | `getValue` |
| `get_list` and `get_*_list` | `Vec<_>` of each scalar kind, durations, and sizes | `getList`, `getStringList`, ... |
| `entries`, `root` | iteration over leaf paths | `entrySet`, `root` |
| `render` | `String` with `RenderOptions` | `root().render(...)` |

An object with at least one non-negative integer key converts to a list when a list is requested, or when it stands next to a list in a concatenation. Other keys are ignored, and gaps between the numbers are closed (`HOCON.md` "Conversion of numerically-indexed objects to arrays"). `CONFIG_FORCE_items_0=a` depends on this.

### 5.5 Error model

```rust
pub enum ConfigError {
  Missing { path }, Null { path }, WrongType { path, expected, actual },
  BadValue { path, reason }, BadPath { text, reason },
  Parse { origin, reason }, UnresolvedSubstitution { origin, path },
  Cycle { chain }, NotResolved { path }, ExpansionExceeded { limit },
  Include { origin, reason }, IncludeDenied { origin, verdict },
  IncludeCycle { origin, chain }, IncludeBudgetExceeded { origin, limit },
  Env { reason },
}
```

A concatenation that mixes kinds fails the parse with `WrongType` for the path of the value, as upstream does.

Each variant's rustdoc names its upstream analogue as "Upstream analogue: Lightbend config `ConfigException.Missing`" and so on. Rustdoc in this family avoids the phrases "Mirrors", "Ported from", "the original", and "corresponding to". The license-header origin classifier reads those phrases as evidence of Pekko origin, and these files are original work. Every error carries the origin line where one exists (`ConfParserTest.lineNumbersInErrors`).

### 5.6 Quint models and MBT

Each `.qnt` has exactly one runtime or io-adaptor MBT registration with positive replays and negative controls in `mbt-replays/`, a `quint-verify/<name>.json` entry, and a committed fixture under `crates/<crate>/tests/` generated by the shared `scripts/quint_run_fixtures.py`. No crate gets an `examples/` directory, which `tools/syn-check` `module-examples` forbids.

| Spec | Owner crate | Bounded state | MBT layer |
|---|---|---|---|
| `config_resolution.qnt` | kernel | 3 keys, merge stacks of depth at most 2, field values from {literal, required substitution, optional substitution, self-concatenation, object}, environment {absent, present}, expansion budget at most 4 | runtime, replayed through `Config::resolve` with an in-memory `EnvProvider` |
| `config_include.qnt` | kernel | 3 documents, include edges {optional, required}, target states {present, missing, escape, absolute}, depth budget 2 | runtime, replayed through `Config` parsing with an in-memory `IncludeResolver` |
| `config_include_sandbox.qnt` | adaptor-std | root plus 2 directories, 1 symbolic link, opt-in flag | io-adaptor, replayed on real temporary directories |
| `config_load_layering.qnt` | facade | layers {force-env, application, reference 1, reference 2}, opt-in flag, one cross-layer substitution | io-adaptor, replayed through `ConfigFactory::load_with` |

Budgets follow `docs/guides/testing-and-verification.md` "Checking Quint Budgets and CI Timeouts". Each `quint-verify` entry starts at `max_steps` 6 and `timeout_sec` 60, with `full_max_steps` 10 and `full_timeout_sec` 90. Counts are integer state variables, never `.size()` inside invariants. A spec that exceeds 48 seconds locally is rewritten, not rerun.

## 6. `fraktor-config-adaptor-std`

- `FsIncludeResolver::new(root)` resolves the target of a request below `root`. The kernel has put the includer's directory before the name of a heuristic `include "x"`, and `include file("x")` is relative to `root`. It runs the domain verdict first (in the kernel), then canonicalizes and rejects any canonical path outside the canonical root, which catches symbolic-link escapes. `FsIncludeResolver::allow_outside_root()` is the explicit opt-in.
- An extensionless target tries `.json` then `.conf`, merging both when both exist, with `.conf` parsed last (`HOCON.md` "Include semantics: file formats and extensions"). `.properties` is not supported in Phase 1.
- `StdEnvProvider` reads `std::env::var_os`. Non-UTF-8 values are `EnvError`, not silently dropped. Name comparison stays case-sensitive on every platform (`HOCON.md` "Note on Windows and case sensitivity of environment variables").
- The adaptor does not parse. It returns `ConfigSource` text through the port, so it depends on `fraktor-config-port` alone. `ConfigFactory::parse_file(path)` and `ConfigFactory::parse_file_any_syntax(basename)` live in the facade, which combines the adaptor's reads with the kernel's parser.

## 7. `fraktor-config` facade

`ConfigFactory` is the deterministic, explicit replacement for the JVM classpath scan of every `reference.conf`.

```rust
let config = ConfigFactory::new()
  .register_reference("fraktor-actor", fraktor_actor::REFERENCE_CONF)
  .load()?;                       // std: reads application.conf / application.json from the working directory
```

Layering, from highest to lowest precedence:

1. `CONFIG_FORCE_*` overrides, only when `LoadOptions::override_with_env_vars(true)` is set. Upstream enables this with the JVM system property `config.override_with_env_vars`. Rust has no system properties, so the switch is an API option.
2. The application layer: an explicit file (`LoadOptions::application_file`), else `application.conf` and `application.json` from the configured directory.
3. Registered references in registration order. The one that is registered first wins, as the first one on the class path does.

Substitutions are resolved twice, as `README.md` "Note about resolving substitutions in `reference.conf` and `application.conf`" describes and the published 1.4.9 jar does:

1. All references are merged and have to resolve without the layers above them, or the load fails. So the application and the `CONFIG_FORCE_` variables cannot complete a reference (`PublicApiTest.referenceConfMustResolveIndependently`), and one reference can read a value of another. The files of Pekko need that: `cluster-sharding/src/main/resources/reference.conf:370` reads `${pekko.cluster.singleton}`. This result is only a check. It uses the default `ResolveOptions` and the environment fallback.
2. The layers above are merged over the unresolved references, and the whole is resolved with the options of the caller. So an application also overrides what a substitution in a reference reads (`PublicApiTest.applicationConfCanOverrideReferenceConf`).

The text of a registered reference cannot have `include` statements. `ParseOptions` choose the syntax of a file, whether it may be missing, and the limits for its includes. Included files have to lie below the directory of the file that the caller names.

With `default-features = false` the facade compiles without `std` and offers `ConfigFactory::layer(&application)`, which puts an already-parsed `Config` over the registered references without an environment.

## 8. Phase 2: Fraktor integration

- **Root namespace.** All Fraktor keys live under `fraktor { ... }`: `fraktor.actor.*`, `fraktor.remote.*`, `fraktor.stream.*`, `fraktor.persistence.*`. There is no `pekko.*` alias. A key-mapping table from Pekko keys goes into the migration guide, and a `docs/pekko-differences/` entry records the namespace.
- **Feature.** Each facade crate gets an optional `config` feature, on by default with `std` and off under `default-features = false`.
- **Reference files.** Each facade ships `reference.conf` and exposes `pub const REFERENCE_CONF: &str = include_str!("../reference.conf");`. The file's keys and comments derive from the matching Pekko v2.0.0 `reference.conf`, so the file carries the Pekko attribution header.
- **Entry points.** `ActorSystem` is defined in `fraktor-actor-kernel`, so a facade cannot add an inherent method to it. Each facade exposes an extension trait behind its `config` feature (for example `ActorSystemConfigExt::from_config`), so `ActorSystem::from_config(&config)` reads as the issue describes once the trait is in scope.
- **Layering.** Facade entry points (`ActorSystem::from_config` and the typed, stream, remote, and persistence equivalents) apply their own `REFERENCE_CONF` with `with_fallback` in a fixed order. There is no global registration, no linker section, and no `unsafe`.
- **Mappers.** `Config` to `ActorSystemSetup` and the typed, stream, remote, and persistence settings live in the facade crates behind the feature. Validation stays in the existing kernel setup types. Kernels never see a `Config`, except `fraktor-remote-kernel` and `fraktor-cluster-kernel`, which parse the `Config` values that arrive in messages (the approved exceptions of section 2.2).
- **Precedence.** Explicit setup values win over config values, which win over reference values. `config_load_layering.qnt` gains a module-reference action for this, replayed through `ActorSystem::from_config`.

## 9. Repository integration

### 9.1 Dependency matrix enforcement

The current check, `scripts/check_crate_dependencies.py`, is a Python CI script. Repository policy routes new or modified CI checks to Rust `xtask`, with pure decisions in an `xtask` domain crate proven in Lean 4 and real-command agreement shown by MBT. The config family therefore gets a new `xtask crate-boundary` command instead of new Python entries.

- Pure decision `boundary_verdict(package_family, dependency_family, kind, optional)` lives in a new no-dependency crate `tools/xtask/crate-boundary-domain`, with a Lean target. It joins the existing `tools/xtask/Cargo.toml` workspace as a zero-dependency member, like `pr-readiness-domain` and `check-domain`, so Aeneas extracts it alone.
- The `crate-boundary` subcommand of `tools/xtask/xtask` reads `cargo metadata --no-deps` and enforces sections 2.1 and 2.2 for every package, including the two approved exceptions of section 2.2. No new lockfile appears. The forward-spec tracer of section 9.3 follows the same shape: a `forward-trace-domain` member and a `forward-trace` subcommand, parsing YAML with `serde-saphyr` 3.1.0 (`default-features = false, features = ["deserialize"]`) as `pr-signal-yaml` does.
- `.github/workflows/ci.yml` and `scripts/check_pr.sh` call it next to the existing Python check. This is a CI change and goes through CI-change review.
- The Python script stays unchanged in Phase 1. Packages outside its `ALLOWED` map are only checked against `DOMAIN_USERS`, so config crates pass it untouched.
- Phase 2 is different. `ALLOWED` has rows for `fraktor-actor`, `fraktor-actor-typed-kernel`, and `fraktor-stream`, and any local `fraktor-*` dependency outside a row is a violation, optional ones included. Each Phase 2 facade slice therefore adds its config crates to that row, or the dependency check moves to `xtask` first. This is open decision OD-17.
- `scripts/select_pr_ci_jobs.py` and its `xtask-domain` shadow (`selection.rs`) map changed paths to heavy PR jobs and fail closed for unknown `crates/` paths. A tooling precursor maps `crates/config/*/` to no heavy job, because no heavy job builds a config crate. Without it, every config PR runs all six heavy jobs.

### 9.2 Other per-crate touches

| Surface | Change |
|---|---|
| Root `Cargo.toml` | Add each crate to `members` and `[workspace.dependencies]` in the slice that creates it. |
| Crate manifests | `version = "0.0.0"`, `publish = false`, `license.workspace = true`, `exclude = ["**/*.qnt"]`, `[lints] workspace = true`. `LICENSE-APACHE` and `NOTICE` are byte-identical copies of the root files, which `scripts/check_crate_packaging.py` enforces. The root `NOTICE` describes the Pekko port, so the standalone extraction rewrites it (OD-15). |
| `scripts/check_pr.sh` and `.github/workflows/ci.yml` | One `cargo check --target thumbv7em-none-eabihf` line per `no_std` crate (domain, port, kernel, facade without default features) in each, because both enumerate their `thumbv7em` crates. The `check_pr.sh` line is scoped with `in_scope`. The `ci.yml` line makes each crate-creating slice a CI change. |
| `tools/lean/targets/` | One JSON per Lean target (`ConfigPath`, `ConfigLiteral`, `ConfigConcat`, `ConfigUnits`, `ConfigMerge`, `ConfigResolve`, `ConfigEnv`, `ConfigInclude`), each with its own `tools/lean/<src_dir>/<Name>.lean` root and `<Name>/{Types,Funs,Proofs,Axioms}.lean`. `lakefile.lean` needs no edit, because it reads the targets directory. |
| `quint-verify/` | One JSON per spec. |
| `mbt-replays/` | One positive registration and at least two negative controls per spec. |
| `tools/syn-check/cohesion.lock` | No change. Layouts in sections 3.2 and 10 stay under both limits. |
| `docs/verification/public-api-coverage.tsv`, `public-api-evidence.json` | Rows and profiles for each new public item in the slice that adds it. |
| `.github/release_workspace.py` | No change. It selects every library under `crates/`, so the family joins the lockstep release set automatically. It stays `publish = false` until cutover. |
| `deny.toml` | No change. The family adds no external crate. |
| PR job selectors | `scripts/select_pr_ci_jobs.py`, `tools/xtask/xtask-domain/src/selection.rs`, and a parity case in `scripts/select_fast_gates_parity_cases.json` gain one rule for `crates/config/*/`, in a tooling precursor. |
| `.github/workflows/codspeed.yml` | No change. It triggers on `crates/*/src/**` and `crates/*/Cargo.toml`, and builds every `[[bench]]` that `benchmarks/codspeed/Cargo.toml` declares, with `--locked`. |
| Standalone lockfiles | `fuzz/Cargo.lock` and `benchmarks/codspeed/Cargo.lock` change whenever a config crate they reach gains a dependency, as when the kernel takes the port. In Phase 2, a lockfile changes only where a standalone package takes a facade's default features. Measured: an optional dependency that no feature activates does not enter a standalone lockfile. That makes `benchmarks/actor-compare/Cargo.lock` and `benchmarks/codspeed/Cargo.lock` change for `fraktor-actor`, and `tools/no-std-reentry-verify/Cargo.lock` for `fraktor-actor-typed-kernel`. |

### 9.3 Forward specifications

Existing `specs/requirements/<domain>/` files are reverse drafts traced to Pekko v2.0.0 sources by `tools/requirements-trace`, which accepts only `reverse-draft` and `reviewed` statuses and Pekko source paths. Config requirements are forward specifications traced to `HOCON.md` and the Lightbend `config` v1.4.9 test suite. They live in `specs/forward/<domain>/` with the same four files (`srs.yaml`, `ears.yaml`, `scenarios.feature`, `links.yaml`) and an `upstream` block instead of `pekko`. A new `xtask forward-trace` command checks them. The Python trace tool is not modified. The forward-spec outline holds the schema.

### 9.4 Fuzzing

Fuzzing follows the shared harness of #983. That harness is a standalone `fuzz/` package excluded from the root workspace, with its own `Cargo.lock`. It runs on a scheduled `ubuntu-latest` workflow and never in `pull_request` or `merge_group` gates.

| Target | Added in | Input | Oracle |
|---|---|---|---|
| `config_parse` | the HOCON core-syntax slice | arbitrary bytes, lossily decoded and also fed as raw UTF-8 when valid | no panic. Every input ends in `Ok` or `ConfigError::Parse`. Nesting, byte, and token budgets hold. Parsing time stays linear in input length, so libFuzzer's `-timeout` flags a hang. |
| `config_resolve` | the merge-stack slice | a structured document built with `arbitrary` from up to 8 keys, substitutions, concatenations, and self-references, rendered to HOCON text | no panic. Every input ends in a resolved `Config`, `Cycle`, `UnresolvedSubstitution`, or `ExpansionExceeded`. The expansion budget holds. Steps stay bounded. |
| `config_include` | the include-relativization slice | a fuzzed in-memory include graph | no panic. Include depth and byte budgets hold. Cycles are reported. |

The fuzz crate depends on `fraktor-config-kernel` by path. Config fuzz targets add no external crate to `fuzz/Cargo.lock` beyond what #983 already admits, including `libfuzzer-sys` under its crate-scoped `NCSA` license exception, and keep `check_cargo_deny_licenses` passing. `libfuzzer-sys` and `arbitrary` appear only in `fuzz/Cargo.lock`, so the product crates keep zero external dependencies and the root `Cargo.lock` is untouched. `scripts/check_cargo_deny_licenses.py` already covers every tracked `Cargo.lock`, including the one under `fuzz/`.

**Regression feedback.** Every crash or hang the fuzzer finds is minimized with `cargo fuzz tmin` and committed in the fix PR as `crates/config/kernel/tests/fuzz_regressions/<target>-<short-hash>.bin`. A stable-Rust `cargo test` (`fuzz_regressions_test.rs`) replays every file in that directory and asserts the same oracle. A hang is asserted as a budget error, not a wall-clock timeout, so the test stays deterministic. The bug PR's shift-left section names `Test Strength` and points at the added file.

### 9.5 Benchmark

One CodSpeed case follows #984. `benchmarks/codspeed/benches/config.rs` adds `config/parse_resolve`. It parses and resolves a fixed `reference.conf` and `application.conf` pair with substitutions, concatenations, and merge stacks, on one thread and deterministically. It asserts the resolved values inside every timed iteration, so a broken resolver fails instead of reporting a faster time. The benchmark package is isolated with its own `Cargo.lock` and gains path dependencies only. The case lands with the `+=` slice, the first point where every resolution shape exists.

## 10. Kernel, adaptor, and facade module layout

```text
crates/config/kernel/src/
  lib.rs, config.rs, config_error.rs, parse.rs, value.rs, resolve.rs, include.rs, query.rs, render.rs
  parse/     token.rs, tokenizer.rs, parser.rs, parse_error.rs, path_key.rs, unquoted.rs, multiline.rs
  value/     config_value.rs, config_object.rs, config_list.rs, config_path.rs, origin.rs,
             concatenation.rs, unresolved.rs
  resolve/   resolver.rs, resolve_options.rs, substitution.rs, delayed_merge.rs, self_reference.rs,
             env_fallback.rs, force_overrides.rs
  include/   include_context.rs, include_options.rs, request_for.rs
  query/     conversion.rs, duration_query.rs, size_query.rs, list_query.rs
  render/    render_options.rs, renderer.rs
crates/config/port/src/
  lib.rs, env_provider.rs, env_error.rs, include_resolver.rs, include_request.rs,
  include_kind.rs, include_outcome.rs, include_error.rs, config_source.rs, source_syntax.rs
crates/config/adaptor-std/src/
  lib.rs, fs_include_resolver.rs, sandbox_root.rs, std_env_provider.rs
crates/config/bundle/src/
  lib.rs, config_factory.rs, load_options.rs, parse_options.rs, std_loader.rs
```

The largest directories hold 9 leaves (the port's `src/`) and 7 leaves (`parse/`, `value/`, `resolve/`, and the domain's `literal/`). The largest same-prefix groups hold 5 leaves (`include_*` in the port) and 4 leaves (`config_*` in `value/`). Both limits (20 leaves, 5 per prefix) hold, so no `cohesion.lock` entry is needed. A sixth `include_*` file in the port needs a directory of its own.

## 11. Policy and licensing

- **Reference sources.** `docs/guides/porting-and-design.md` permits Apache Pekko v2.0.0 sources, the Rust standard library, and public dependency documentation. Phase 0 amends that list, for `fraktor-config-*` only, to also permit Lightbend `config` v1.4.9 `HOCON.md`, `README.md`, and the test suite under `config/src/test` (Apache-2.0, `LICENSE-2.0.txt`, no `NOTICE` file at that tag). Reading `config/src/main` stays prohibited. The owner approved this amendment on 2026-12-18 (OD-1).
- **Test cases.** Conformance tests are written fresh from the behavior each upstream case names. The inventory links each fraktor test to the upstream case by name. No upstream test body or vector list is copied (OD-2).
- **Headers.** Kernel, port, domain, adaptor, and facade files are original work with `// SPDX-License-Identifier: Apache-2.0` only. Phase 2 `reference.conf` files derive from Pekko and carry the Pekko attribution header.

## 12. Alternatives rejected

| Alternative | Reason |
|---|---|
| Depend on an existing HOCON crate | It would add external runtime dependencies and `std` to the family, and fix the API before the Fraktor workload has shaped it. |
| Scaffold all five crates in the first PR | An empty crate is a horizontal split with nothing to verify. Each crate enters with its first real code. |
| Typestate `Config<Resolved>` | It breaks reading values that do not involve substitutions before `resolve()`, which upstream supports and Pekko startup relies on. |
| `ConfigFactory` in `fraktor-config-adaptor-std`, as issue #974 decision 1 lists | The adaptor would depend on the kernel, unlike every other adaptor, and the facade would hold only re-exports, which `module-wiring` forbids. The adaptor keeps the std I/O. The facade keeps the layering (OD-16). |
| Floating-point durations and sizes | Aeneas does not extract floating point, and floats lose precision on large values. Exact decimals with truncation are provable. |
| Global `reference.conf` discovery (linker sections, `inventory`-style registration) | Not deterministic across `no_std`, Wasm, and `std`, and it needs `unsafe` or an external crate. |
| `pekko.*` alias keys | Two namespaces double every lookup and hide typos. A migration table is cheaper. |
| Extend the Python dependency and trace checkers | Repository policy routes CI check changes to `xtask` with Lean and MBT. |

## 13. Phase 1 non-goals

- `include classpath(...)`. Rust replaces it with `include_str!` and `ConfigFactory::register_reference`.
- `include url(...)` and every network fetch.
- Java `.properties` parsing and mixing, including `include "foo"` probing for `.properties`.
- `ConfigBeanFactory` and any reflection-style binding.
- `serde::Deserialize` integration, deferred to Phase 2 or later as an optional feature or a `fraktor-config-serde` crate.
- JVM system properties as an override layer, class-loader selection, and `ConfigFactory` caches and invalidation.
- `getPeriod` and `getTemporal`, which return `java.time` types with no Rust standard equivalent.
- The `ConfigDocument` and `ConfigNode` editing API.
- Java serialization of config values and origins.

## 14. Decisions

Phase 0 review settled every decision below. The outcome column is the approved result.

| ID | Decision | Approved outcome | Applies to |
|---|---|---|---|
| OD-1 | Permit Lightbend `config` v1.4.9 `HOCON.md`, `README.md`, and `config/src/test` as reference sources for `fraktor-config-*` | Permitted for `fraktor-config-*` only. `config/src/main` stays prohibited. | Phase 0 PR |
| OD-2 | Port upstream test bodies or vectors verbatim, or re-author from named behavior | Re-author. Link by case name only. | first conformance test |
| OD-3 | Enforce the boundary and forward trace with new `xtask` commands, or extend the Python scripts under an exception | New `xtask` commands | first crate PR |
| OD-4 | `${NAME[]}` environment list expansion in Phase 1 | In scope | environment slice |
| OD-5 | `+=` separator in Phase 1 | In scope | self-reference slice |
| OD-6 | `include required(...)` and extensionless includes (`.json`, `.conf` only) | In scope | include slices |
| OD-7 | Numerically indexed object to list conversion | In scope (needed by `CONFIG_FORCE_items_0`) | lists slice |
| OD-8 | `withOnly`, `without`, `atPath`, `atKey`, `withValue`, `checkValid`, `resolveWith` | Defer to Phase 2 | none |
| OD-9 | `render` and origin descriptions in Phase 1 | In scope (Pekko `log-config-on-start` needs it) | render slice |
| OD-10 | Negative durations | `get_duration` rejects them with `BadValue`. `get_duration_nanos` returns `i128`. Recorded in `docs/pekko-differences/1010-config-negative-duration.yaml`. | units slice |
| OD-11 | Fractions finer than one nanosecond or one byte | Truncate toward zero with exact decimals. Recorded in `docs/pekko-differences/1010-config-sub-unit-truncation.yaml`, because upstream documents no rounding rule below one unit. | units slice |
| OD-12 | Default `include file(...)` sandbox | On by default with an explicit opt-out. Recorded in `docs/pekko-differences/`. | sandbox slice |
| OD-13 | Release policy | `publish = false`, version `0.0.0`, part of the lockstep set until extraction | first crate PR |
| OD-14 | Remote and persistence integration | Blocked until the `fraktor-remote` and `fraktor-persistence` facade crates exist on `main` | Phase 2 |
| OD-15 | `NOTICE` for config crates | Byte-identical copy of the root `NOTICE`, as `check_crate_packaging.py` requires. The standalone extraction writes its own. | first crate PR |
| OD-16 | Place `ConfigFactory` and the `reference.conf` / `application.conf` layering in the facade, with std I/O in the adaptor, instead of all in the adaptor as issue #974 decision 1 lists | The facade placement (section 2) | facade slice |
| OD-17 | Phase 2 `ALLOWED` rows in `scripts/check_crate_dependencies.py`: a data edit per facade, or move the check to `xtask` first | One-row data edit per facade | Phase 2 |

OD-1, OD-10, and OD-11 were approved by the owner on 2026-12-18. The other decisions were approved in the Phase 0 split-plan and CI reviews.
