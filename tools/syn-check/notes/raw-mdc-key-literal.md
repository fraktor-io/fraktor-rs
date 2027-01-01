# raw-mdc-key-literal (#4095, no legacy lint)

`Slf4jLogger` puts six facts of a log event in the MDC under fixed names (`event/slf4j/Slf4jLogger.scala:70-75` of Apache Pekko v2.0.0). `MdcKeys` in `crates/actor/domain/src/event/mdc_keys.rs` holds these names. Before #4095, four production files spelled them on their own, and the loggers and the test kit could drift apart. This rule keeps the one definition.

## What it reports

A string literal in production code under `crates/*/src` whose value is exactly one of these keys:

| Key | Constant |
|---|---|
| `pekkoSource` | `MdcKeys::SOURCE` |
| `sourceThread` | `MdcKeys::THREAD` |
| `pekkoTimestamp` | `MdcKeys::TIMESTAMP` |
| `sourceActorSystem` | `MdcKeys::ACTOR_SYSTEM` |
| `pekkoAddress` | `MdcKeys::ADDRESS` |
| `pekkoUid` | `MdcKeys::UID` |

It also reads the string literals among the tokens of a macro call. It expands no macro.

## What it does not report

- `crates/actor/domain/src/event/mdc_keys.rs`, which defines the keys.
- Test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, and `tests/`), items under a literal `#[cfg(test)]`, examples, and benches. A test states the expected name itself, so that it fails when the constant changes.
- Doc comments and other attributes.
- A longer text that contains a key, such as a format string, and a byte string.
- Other keys, such as `pekkoTags`, which only the typed actors set.

## How to fix a finding

Use the constant. A crate without `fraktor-actor-domain` reads the entries through `Slf4jMdc` or `Slf4jRecord` of `fraktor-actor-kernel`.

A change of a key changes `MdcKeys` and the table `KEYS` in [the rule](../src/rules/raw_mdc_key_literal.rs).

## Verification

The rule compares one literal with a fixed list. It resolves no names and keeps no state (#1982), so it has no Quint model and no Lean target. [The tests](../tests/raw_mdc_key_literal.rs) cover each key, the exemption, and the files out of scope.
