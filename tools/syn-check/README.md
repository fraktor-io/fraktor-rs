# syn-check

fraktor-rs の構造ルールを検査する静的チェッカーである。旧 fraktor-rs が dylint で運用していた lint のうち 10 本を、syn の上に移植した。旧 lint に無い規則として、`lock-callback`（#1266）、`inline-qualified-path`（#2265）、`tell-self-sender`（#1845）を足した。stable の toolchain で動く。検査対象のコードはコンパイルしない。

状態は運用中である。CI（`.github/workflows/ci.yml` の `check` ジョブ）では、PR・`merge_group`・`main` への `push`・手動 `workflow_dispatch`（`jobs=all` または `jobs=check`）で全クレートに対して `syn checker` を実行する（#2043）。ローカルの `scripts/check_pr.sh` では、Rust 非変更時は `syn-check` 段を省略し、`tools/syn-check` のみの変更時は `syn-check` 試験と全クレート検査を実行し、Rust 変更時（または `--all` 指定時）に全クレートへ `syn checker` を実行する。

## 使い方

```sh
cd tools/syn-check
cargo build --release --locked
./target/release/syn-check <検査するパス>...
```

パスはファイルでもディレクトリでもよい。ディレクトリの下の `.rs` ファイルをすべて検査する。`target` と、名前が `.` で始まるディレクトリは飛ばす。

パスは相対パスで渡す。パスで適用範囲を決めるルールは、渡された形のパスを見る。絶対パスで渡すと、親ディレクトリの名前（`tests` や `target`）が判定に混ざる。

| オプション | 意味 |
|---|---|
| `--layout <ng\|legacy>` | パスで適用範囲を決めるルールが仮定する配置。既定は `ng` |
| `--rules <id,id,...>` | Select rules by ID. Run `--list-rules` to see the rule ids. |
| `--format <json\|text>` | 出力の形式。既定は `json` |
| `--ledger <path>` | 組み込みの `rules.json` の代わりに `<path>` の設定を読む。外部のソースツリーと試験の再生用で、走査するパスまたはファイルが `tools/syn-check/rules.json` を持つチェックアウトの中にあれば、終了コード 2 で拒む（#1873, #1938） |
| `--list-rules` | ルールの id を出して終わる |

終了コードは 3 通りである。

| 終了コード | 意味 |
|---|---|
| 0 | 違反なし（警告だけの場合は成功） |
| 1 | 違反がある。または、パースできないファイルがある |
| 2 | 使い方の誤り、または入出力のエラー |

JSON の出力は次の形である。

```json
{
  "tool": "syn-check", "version": "0.1.0", "layout": "ng", "clean": false,
  "rules": ["mod-file", "module-examples", "..."],
  "summary": {
    "files_checked": 1, "violations": 1, "violations_by_rule": {"type-per-file": 1},
    "warnings": 0, "warnings_by_rule": {},
    "parse_failures": 0, "elapsed_ms": 1
  },
  "violations": [
    {"rule": "type-per-file", "path": "crates/x/src/a.rs", "line": 3, "column": 1, "message": "..."}
  ],
  "parse_failures": [{"path": "crates/x/src/c.rs", "message": "..."}]
}
```

## ルール

| id | 旧 lint | 何を違反にするか | 配置で変わるか | 移植メモ |
|---|---|---|---|---|
| `function-complexity` | — | 本番関数の循環的複雑度または認知的複雑度が設定上限を超える | 変わらない | [設定と実行方法](notes/function-complexity.md) |
| `mod-file` | mod-file-lint | `mod.rs` という名前のファイル | 変わらない | [notes/mod-file.md](notes/mod-file.md) |
| `module-examples` | module-examples-lint | ライブラリのクレートの `examples/` に置いた example | 変わる | [notes/module-examples.md](notes/module-examples.md) |
| `type-per-file` | type-per-file-lint | 1 ファイルに 2 つ以上ある `pub` の struct、enum、trait | 変わらない | [notes/type-per-file.md](notes/type-per-file.md) |
| `type-file-name` | #1605 | The filename must match the full snake_case name of each public struct, enum, or trait. Severity is configured in `rules.json`. | No | [notes/type-file-name.md](notes/type-file-name.md) |
| `tests-location` | tests-location-lint | 本番ファイルの中のテスト（`mod tests { }`、試験のビルドかどうかで有無が変わる cfg のアイテム、`#[test]`）。抑制できない | 変わらない | [notes/tests-location.md](notes/tests-location.md) |
| `use-placement` | use-placement-lint | ファイルやモジュールの冒頭に無い `use` と `mod`、関数内の `use`。テスト、ベンチ、example のファイルは対象外 | 変わらない | [notes/use-placement.md](notes/use-placement.md) |
| `ambiguous-suffix` | ambiguous-suffix-lint | Manager、Util、Facade、Service、Runtime、Engine で終わる名前 | 変わらない | [notes/ambiguous-suffix.md](notes/ambiguous-suffix.md) |
| `rustdoc` | rustdoc-lint | doc コメントの中の日本語と、`ignore` つきのコードフェンス | 変わらない | [notes/rustdoc.md](notes/rustdoc.md) |
| `module-wiring` | module-wiring-lint | 末端モジュールの直属親以外での再エクスポート、末端モジュールの `pub mod`、`#[path]`、`include!` | 変わらない | [notes/module-wiring.md](notes/module-wiring.md) |
| `port-adaptor-boundary` | port-adaptor-boundary-lint | adaptor の公開 struct が kernel の具象 API をフィールドに持つこと | 変わる | [notes/port-adaptor-boundary.md](notes/port-adaptor-boundary.md) |
| `cfg-std-forbid` | cfg-std-forbid-lint | kernel の `#[cfg(feature = "std")]` と `use std::...` | 変わる | [notes/cfg-std-forbid.md](notes/cfg-std-forbid.md) |
| `lock-callback` | なし（#1266） | ロックのガードが生きている区間での `Waker::wake`、`MessageEnvelope` に型を尋ねる関数、閉包と関数の値の呼び出し、境界つきの型引数の `Clone`・`PartialEq`・`PartialOrd`・`Ord` の実装の呼び出し、利用者のキー（境界つきの型引数と `TimerKey`）の比較と、それで引く `HashMap` などの操作、`publish`・`report_failure`・`report_dispatch_failure`、`dyn` か閉包の型のフィールドを代入で置き換えて古い値を落とすこと。`with` の区間の中では、引数でない閉包の呼び出しを除いて同じ（#4077）。`Runnable` を走らせることと落とすこと（#2617）。試験、ベンチ、example のファイルと、`RawLock` を実装する impl の `lock`・`try_lock` の本体は対象外 | 変わらない | [notes/lock-callback.md](notes/lock-callback.md) |
| `inline-qualified-path` | なし（#2265） | `use`・`extern crate`・属性・可視性制限・マクロ本体の外に書かれたインライン完全修飾パス（先頭 `::`、`core::*` / `alloc::*` / `std::*` / `crate::*` / `fraktor_*::*`、2 段以上のモジュール階層を直接たどる 3 セグメント以上のパス）。`tests/`・`examples/`・`benches/` を含む全ファイルが対象 | 変わらない | [notes/inline-qualified-path.md](notes/inline-qualified-path.md) |
| `tell-self-sender` | なし（#1845） | `tell`・`send_message` の送り手に宛先自身（同じ式、`.clone()`・`&` つき、同じ関数で束ねた別名）を渡すこと。直し方は `recipient.no_sender()` か原典の送り手。宛先が dead letters のときと、試験、ベンチ、example のファイルは対象外 | 変わらない | [notes/tell-self-sender.md](notes/tell-self-sender.md) |
| `package-cohesion` | なし（#920） | ディレクトリの直下に 21 個以上の末端モジュールを置くことと、同じディレクトリで同じファイル名の接頭辞（いずれかの `_` より前の部分。`coordinated_shutdown_x` は `coordinated` と `coordinated_shutdown` の両方に数える）を持つ末端モジュールを 6 個以上置くこと。`foo_*` が 1 つでもあれば、頭の `foo.rs` も（末端モジュールでも、`foo/` を持つモジュールのルートでも）`foo_` の組に数える。上限を超えたまま残す行は `tools/syn-check/cohesion.lock` に固定する。試験と、クレートのルート（パッケージの `src/lib.rs`・`src/main.rs`・`build.rs`）と、同名のディレクトリを持つモジュールのルートと `mod.rs` は数えない | 変わらない | 下の「package-cohesion と cohesion.lock」 |
| `no-compat-shim` | なし（#1078） | `#[deprecated]`、移した型と同じ名前で生成引数の無い `pub type A = <path>::A;`、glob の `pub use`。全ファイルが対象 | 変わらない | [notes/no-compat-shim.md](notes/no-compat-shim.md) |
| `hand-over-order` | なし（#105） | 待っている実行をロック無しで受け渡す両側（`waiting_run.rs` の全体、`status.rs` の `is_closed_seq_cst` と `become_closed`、`settle_attention.rs` の `raise_end` と `is_end_raised`）と、終わりを頼む側と仕事を終えた側が読み合う数（`reservation_tracker.rs` の `release` と `live`）で、`SeqCst` より弱い順序を使うこと。対象のファイルか関数が無くなったことも違反にする | 変わらない | [notes/hand-over-order.md](notes/hand-over-order.md) |
| `drop-isolated-field` | None (#4009) | In `crates/<group>/<role>/src/**` (excluding `domain`, `port`, and tests), a `struct` field, `enum` variant field, or `type` alias whose written type contains a collection of user values (a type parameter of the item, `dyn Any`, `dyn Fn*`, `dyn Future`, or a type/trait in the constant payload table) that is not the direct argument of `DropOneByOne`. For converted `GUARDED` types, any field that is not `DropOneByOne`, `UserValue`, a scalar/string, or listed in `inert` — or a missing guarded file/type — is also a violation. Pre-existing findings are pinned in `drop-isolation.lock`. | Unchanged | [notes/drop-isolated-field.md](notes/drop-isolated-field.md) |
| `testkit-assertion-drop` | None (#4009) | In `crates/*-testkit/*/src/**`, `crates/*-testkit-typed/*/src/**`, and `crates/*-tck/*/src/**` (excluding tests): a non-`pub` method that takes `self` and returns `Option` or `Vec` of user values instead of `DropOneByOne`; an `expect_*`, `receive_*`, or `request_next*` function that can panic and does not first put its by-value generic parameter into `UserValue::new` or `DropOneByOne`; and a `pub` `expect_*`, `receive*`, or `fish_*` function that can panic and returns `Vec` of user values without `DropOneByOne` in its body. Methods of a trait are exempt from the first and the third check. Pre-existing findings are pinned in `drop-isolation.lock`. | Unchanged | [notes/testkit-assertion-drop.md](notes/testkit-assertion-drop.md) |
| `drop-isolated-local` | None (#4148) | In `crates/<group>/<role>/src/**` (excluding `domain`, `port`, and tests), a by-value parameter that owns a user value and whose first use is not inside `UserValue::new`, `DropOneByOne`, or `ActorError::into_parts`, in a function that has `assert!`, `assert_eq!`, `assert_ne!`, or `panic!`, or that makes the parameter a text (`.text()`, `.to_string()`, `format!`, `format_args!`, `write!`, `writeln!`). Below `crates/stream/kernel/src/kernel/operators/`, also a `==` or `!=` next to a type parameter bounded by `PartialEq` or `Eq` that is not written inside a catcher such as `catch_unwind` or `StreamError::catching`, and a call outside a catcher of a function of the same file that has such a comparison. Pre-existing findings are pinned in `drop-isolation.lock`. | Unchanged | [notes/drop-isolated-local.md](notes/drop-isolated-local.md) |
| `drop-isolated-functions` | None (#4178) | In the same files: two or more fields of one `struct` or `enum` variant, two or more by-value parameters that one `move` closure or `async move` block names, two or more by-value parameters of one `async fn` (`self` included), or two or more parameters that one guard gets, as in `UserValue::new((f, g))`, that own a user value outside `UserValue` and `DropOneByOne` (a guard that the closure or the block makes itself does not count, and each part of a tuple or an array counts by itself), when at least one is a function of the user (`dyn Fn*`, `impl Fn*`, a type parameter bounded by `Fn*`, an alias of one in the same file, or a name in `HOLDERS` such as `CompletionMatcher`, while the file that defines it holds the function without a guard). Pre-existing findings are pinned in `drop-isolation.lock`. | Unchanged | [notes/drop-isolated-functions.md](notes/drop-isolated-functions.md) |
| `drop-isolated-unwind` | None (#4178) | In the same files: a by-value parameter that owns a user value and whose first use is not inside a guard (one that only a `move` closure or an `async move` block makes does not count for what runs outside of it, and none counts for what is in front of it), in a function that clones a parameter whose type is a type parameter or a container of one, such as `Option<T>`, calls `.copy(..)` of a registered cast, throws a panic again (`resume_unwind`, `resume_panic`), or hands a closure to `.catch_send(..)` or `.refuse_late_on_unwind(..)`. Pre-existing findings are pinned in `drop-isolation.lock`. | Unchanged | [notes/drop-isolated-unwind.md](notes/drop-isolated-unwind.md) |
| `exception-type-name` | None (#3038) | In `crates/*/src/**`, a `struct`, `enum`, or `type` whose name ends in `Exception`. Rename it to `<Stem>Error`. Test files and `#[cfg(test)]` items are exempt. | Unchanged | [notes/exception-type-name.md](notes/exception-type-name.md) |
| `generic-exception-usage` | None (#3040) | In `crates/*/src/**`, a string literal that starts with `"IllegalArgumentException` or `"IllegalStateException`, and a constructor of these types or, outside `crates/stream/`, of `IllegalStateError`. Return a typed domain error. Test files, `#[cfg(test)]` items, and the strings of `cause_hierarchy.rs` are exempt. | Unchanged | [notes/generic-exception-usage.md](notes/generic-exception-usage.md) |
| `direct-context-id` | None (#4064) | A call, a function value, or an import of `ExecutionHost::context_id` or `execution_context_id`. Use `effective_context_id` in the actor kernel and `WeakActorSystem::caller_context_id` elsewhere. `impl ExecutionHost` blocks, the files that define the name, and test, bench, and example files are exempt. | Unchanged | [notes/direct-context-id.md](notes/direct-context-id.md) |
| `raw-mdc-key-literal` | None (#4095) | In `crates/*/src/**`, a string literal that is exactly one of the six MDC keys of `Slf4jLogger`. Use the constant of `MdcKeys`. `crates/actor/domain/src/event/mdc_keys.rs`, test files, and `#[cfg(test)]` items are exempt. | Unchanged | [notes/raw-mdc-key-literal.md](notes/raw-mdc-key-literal.md) |

`lock-callback` は #1287 から既定で有効で、違反は既定の `syn checker` の段で落ちる。経緯は [notes/lock-callback.md](notes/lock-callback.md) にある。

移植メモは、旧 lint のどの関数をどう写したか、写せなかったもの、例外規定、既知の限界、要判断を、ルールごとに書いている。

旧 lint のうち 2 本は入れていない。redundant-fqcn は、`use` のスコープと名前衝突のモデルが要るので見送った。let-underscore-forbid は型情報が要るので syn では作れない。clippy の `let_underscore_must_use` で代替する方針が決まっている。

## package-cohesion と cohesion.lock

`package-cohesion` は、1 つのディレクトリに末端モジュールが平たく積み上がるのを止める（#920）。数えるのは、直下の `.rs` のうち、試験、同名のディレクトリを持つモジュールのルート、`mod.rs`、Cargo のターゲットの置き場（パッケージ直下の `examples/`・`benches/` と `src/bin/` の下）、クレートのルート（`Cargo.toml` に `[package]` のあるディレクトリの `build.rs` と、その `src/lib.rs`・`src/main.rs`）を除いたものである（#1078、#1079）。モジュールのディレクトリに置いた `lib.rs`・`main.rs` は普通の末端モジュールとして数える。試験かどうかはリポジトリからの相対パスで判定するので、`tests` や `target` という名前のディレクトリの下に置いたチェックアウトでも数える。ターゲットの置き場の行は読み飛ばす。直下が 20 個（`FLAT_LIMIT`）を超えるか、ファイル名の同じ接頭辞（いずれかの `_` より前の部分）を持つものが 5 個（`PREFIX_LIMIT`）を超えると違反になる。接頭辞の組には頭のファイルも入る（#1079）。`foo_*` の末端モジュールが 1 つ以上あるとき、`foo.rs` は末端モジュールでも、`foo/` を持つモジュールのルートでも `foo_` の組に 1 つと数える。ディレクトリ全体の数には、これまでどおり末端モジュールだけを数える。

上限を超えたまま `main` に入っている行は `tools/syn-check/cohesion.lock` に 1 行ずつ固定する。書式は `<ディレクトリ> <グループ> <上限> #<issue>` で、空白で区切る（例: `crates/stream-testkit/bundle/src/testkit graph 9 #1083`）。4 つ目の欄は行を消す burn-down の issue（#1080 の波のうち #1081 から #1084）を指し、違反のメッセージに添える。グループの `-` はディレクトリ全体、それ以外はファイル名の接頭辞を表す。固定した値は今の数とちょうど一致しなければならず、減らせるだけで増やせない。

- 数が減ったら、同じ変更で行の値を下げるか、上限内に戻ったら行を消す。
- 行を足す、値を上げる変更は、base のチェッカーが落とす。base のバイナリは自分の版の `cohesion.lock` を埋め込んでいて、候補の行が base に無いか base より大きいと、その行を違反にする（#1078）。
- 行のあるディレクトリは閉じている。base のバイナリは、ビルドした版の固定されたディレクトリのファイル名を埋め込んでいて、候補のディレクトリに base に無い末端モジュールがあると違反にする。入れ替えも名前の変更も同じである。許されるのはファイルを消すことと外へ移すことだけで、新しいファイルはサブモジュールに置く。
- どの行も、開いている burn-down の issue を指さなければならない（#1172）。`syn-check lock-issues` が、issue の欄の無い行、#1081 から #1084 の外を指す行、閉じた issue を指す行を、行と issue を名指しして落とす（終了コード 1）。issue の状態は `gh issue view` で 1 回の実行につき 1 度だけ読む。読めなければ 0.5 秒と 2 秒をおいて 2 回まで読み直し、それでも読めなければ、lock の違反ではなくネットワークか GitHub API の失敗であると書いて終了コード 2 で止まる。CI でこれを走らせるジョブは `issues: read` と `GH_TOKEN` を持たなければならず、`xtask check-workflows` が `main-pr-ci.yml` の呼び出しと合わせて検査する。判定は `cohesion-domain` の `track` で、Lean 4（`tools/lean/tooling/Cohesion.lean` の `gate_sound`・`gate_complete`）で証明する。CI は `syn checker` の段で走らせ、`scripts/check_pr.sh` も同じコマンドを走らせる。ネットワークの無い手元では `cargo run --release --manifest-path tools/syn-check/Cargo.toml -- lock-issues --offline` が、閉じた issue の検査だけを飛ばし、飛ばしたことを標準エラーに書く。burn-down の issue を閉じるのは、その issue を指す行が無くなってからにする。行を残したまま閉じると、以後のすべての変更の `syn checker` が落ちる。
- 判定は `cohesion-domain` の `judge` が一手に行い、Lean 4（`tools/lean/tooling/Cohesion.lean`）で証明し、`specs/cohesion.qnt` の 2 つのチェックアウトのモデルを `tests/cohesion.rs` が本物のバイナリで両方の役割について再生する。
- 数えるファイルの判定は `cohesion-domain` の `is_leaf` で、Lean 4 で証明し、`specs/cohesion_leaf.qnt` のパッケージのモデル（上限ちょうどと 1 つ超えの境目を含む）を `tests/cohesion_leaf.rs` が本物のバイナリで再生する。
- 頭が組に入るかの判定は `cohesion-domain` の `head_joins` で、Lean 4 で証明し、`specs/cohesion_head.qnt` の 1 つの組のモデルを `tests/cohesion_head.rs` が本物のバイナリで再生する。モデルは、頭の 2 種類それぞれの上限ちょうどと 1 つ超えの境目、組に入らない `mod.rs`・クレートのルート・試験のファイル、組に入った頭がディレクトリ全体の数を増やさないことを含む。組に入った頭は、違反のメッセージに `N files (N-1 leaves and the head foo.rs)` と書く。
- `--cohesion-baseline` は外部のソースツリー用である。走査するパスまたはファイルが `tools/syn-check/cohesion.lock` を持つチェックアウトの中にあるときは、そのチェックアウトより上のディレクトリから走査した場合も含めて、終了コード 2 で拒む（#1077, #1938）。判定は `cohesion-domain` の `lock_source` で、Lean 4（`tools/lean/tooling/Cohesion.lean` の `embedded_lock`・`external_lock_exact`・`refused_lock_exact`）で証明する。`cohesion.lock` を変えた変更は、`scripts/check_pr.sh` でも CI でも `syn checker at the base` を通る。
- 直し方は、関係するファイルを `<name>.rs` を入口にした `<name>/` のサブモジュールにまとめ、呼び出し側を直接移し、互換のための再エクスポートを残さないことである。Pekko の 1 つのソースファイルから複数の公開型を移植したときの置き方は [移植ルール](../../docs/guides/porting-rules.md) にある。

## The drop isolation rules and `drop-isolation.lock`

Pre-existing findings of `drop-isolated-field`, `testkit-assertion-drop`, `drop-isolated-local`, `drop-isolated-functions`, and `drop-isolated-unwind` on `main` are pinned in `tools/syn-check/drop-isolation.lock` (#4009). Each row uses the format `<rule> <file> <count> #<issue>`, and lines starting with `#` are comments. The count must match the current number of findings exactly and may only shrink.

- Covered findings emit `warning[<rule>]` (one per finding) instead of failing the build. On GitHub Actions, one `::warning::` summary annotation for each rule reports the remaining total.
- When a change reduces the findings in a file, lower the row count in the same change, or delete the row when the count reaches 0. Adding rows or raising counts is rejected by `syn checker at the base`. Moving a listed file drops its row, so convert it in the move change.
- The base checker skips rows for rules it does not know so later rules can land with their own rows, and a check that finds more than before needs a rule name of its own; the candidate binary and `syn-check lock-issues` still reject unknown rule names.
- Every row references its open burn-down issue (`#4089` for actor and coordination, `#4090` for remote/cluster/discovery/edge, `#4091` for stream, `#4092` for persistence). The rows of `drop-isolated-local`, `drop-isolated-functions`, and `drop-isolated-unwind` name `#4157` for every crate group. `syn-check lock-issues` rejects rows pointing to closed issues.
- Once 0 rows remain, `warning[empty-drop-isolation-lock]` is emitted until the lock file and ratchet code are deleted. A missing lock file is treated as 0 rows.
- Verdicts reuse `cohesion-domain`'s `judge` with a limit of `0`. `tests/drop_isolation.rs` verifies every verdict using the real binary across base and candidate checkouts.

See [notes/drop-isolated-field.md](notes/drop-isolated-field.md), [notes/testkit-assertion-drop.md](notes/testkit-assertion-drop.md), [notes/drop-isolated-local.md](notes/drop-isolated-local.md), [notes/drop-isolated-functions.md](notes/drop-isolated-functions.md), and [notes/drop-isolated-unwind.md](notes/drop-isolated-unwind.md) for the rule tables and known limits.

## 抑制コメントは使えない（#1044）

違反を抑制する手段は無い。規則に当たったら、規則の目的に合う構造（モジュールの置き方、名前の付け方、参照の仕方）に直す。

`syn-check:` で始まるコメントは、規則も理由も問わず、それ自体がルール `suppression` の違反になり、何も抑制しない。`allow(..)`、`allow-file(..)`、承認の記載を書いた理由、規則を並べた指定のどれも同じである。行のコメント、行末のコメント、ブロックのコメント、doc コメントのどれに書いても、大文字で書いても、`--rules` でどのルールを選んでも報告する。

旧 lint は `#[allow(<lint>)]` 属性で許可していたが、新チェッカーは `#[allow]` 属性も読まない。

設計と、CI での守り方は [docs/design/issue-1044-syn-check-suppression.md](../../docs/design/issue-1044-syn-check-suppression.md) にある。

## 配置（layout）

3 つのルールは、ファイルの置き場所で適用範囲が決まる。旧 fraktor-rs と fraktor-rs では配置が違うので、述語を 2 組持つ。

| | `ng`（既定） | `legacy` |
|---|---|---|
| クレートの置き場所 | `crates/<crate>/` | `modules/<crate>/` |
| プラットフォーム非依存のコード | `crates/<crate>/src/kernel.rs` と `src/kernel/**` | lint を有効にしたクレート（ルートの `#![deny(cfg_std_forbid)]`） |
| std 実装のコード | `crates/<crate>/src/adaptor.rs` と `src/adaptor/**` | `modules/<name>-adaptor-std/src/**` |
| kernel（core）からの import | `crate::kernel::...`、`fraktor_<name>::kernel::...` | `fraktor_*_core*::...` |

`legacy` は、旧 UI テストと旧コーパスを判定するために残している。`ng` の述語は現行の `crates/` 構成で運用中である。

## 検証の結果

### 旧 UI テストとの対応

旧 lint の UI テスト（`tests/ui/*.rs` と `.stderr`）を `tests/ui/legacy/` にそのまま取り込み、新チェッカーの結果と突き合わせた。期待は `.stderr` の診断の位置から機械的に読む。

- 9 本の旧 lint の 65 ケースのうち、60 ケースが一致した。残る 5 ケースは意図した差異で、不一致は 0 件である。
- 5 ケースは、旧 lint が `#[allow]` 属性か許可コメントで通していたケースである。新チェッカーには抑制の手段が無いので、旧 lint が許可していた箇所も違反として報告する（#1044）。フィクスチャは取り込んだときのまま変えていない。`.stderr` も 1 つも変更していない。
- ルールごとの対応表は `tests/ui/legacy/<旧 lint>/RESULTS.md` に、まとめは [tests/ui/legacy/SUMMARY.md](tests/ui/legacy/SUMMARY.md) にある。どちらもテストが生成し、古くなるとテストが落ちる。
- tests-location は旧 UI テストが同梱されていなかった。旧 `lib.rs` の分岐を合成フィクスチャ 16 件で覆った。期待値は旧 `lib.rs` の読解から書いたもので、旧 lint を走らせた結果ではない。

取り込みの経緯は git で追える。最初のコミットが旧 UI テストの verbatim なコピーで、フィクスチャの変更はその後のコミットの差分として見える。

### 旧コーパスでの件数

旧 fraktor-rs（`j5ik2o/fraktor-rs` の `fea328f`）の `modules/` に走らせた。対象は 2,689 ファイルで、パースの失敗は 0 件である。同梱のスパイク（`spike/main.rs`）を同じコーパスでビルドして走らせると、スパイクの報告どおり 4 件、14 件、3 件が再現した。

スパイクの 3 ルールとの比較は次のとおりである。

| ルール | スパイク | 新チェッカー | 差異の理由 |
|---|---|---|---|
| mod-file | 4 件 | 4 件 | 同じ 4 ファイル（`tests/common/mod.rs` が 3 件、`tests/support/mod.rs` が 1 件） |
| type-per-file | 14 ファイル | 4 ファイル | 下の表 |
| use-placement | 3 件 | 0 件 | 旧 lint の文面どおりにテストも検査すると 248 件になる。3 件はスパイクと同じ箇所で、245 件はスパイクが写していなかった「関数内の `use`」の検出である。248 件すべてがテストかベンチのファイルにあり、そのファイルを対象外にしたので 0 件になった |

type-per-file の 14 ファイルの内訳は次のとおりである。

| ファイル数 | 新チェッカー | 理由 |
|---|---|---|
| 9 | 報告しない | スパイクは `pub type` を数えていた。旧 lint は struct、enum、trait だけを数える。`utils-core/src/sync.rs`（cfg で切り替える同名 alias、スパイクは 6 型と報告）もここに入る |
| 1 | 報告しない | `utils-core/src/sync/shared/shared_bound.rs`。`pub trait SharedBound` が `#[cfg(target_has_atomic = "ptr")]` とその否定の下に 1 つずつある。例外規定が 1 つとして数えた |
| 4 | 報告する | 公開型が 2 つある。旧コードは 4 ファイルとも `#![allow(multiple_type_definitions)]` で許可していた |

全 10 ルールの結果は次のとおりである。「テスト側のパス」は、`tests.rs`、`*_test.rs`、`*_tests.rs` と、`tests`、`benches`、`examples` ディレクトリの下を指す。

| ルール | 件数 | テスト側のパス | それ以外 | それ以外の内訳 |
|---|---|---|---|---|
| `mod-file` | 4 | 4 | 0 | |
| `module-examples` | 0 | 0 | 0 | |
| `type-per-file` | 4 | 0 | 4 | 旧コードが `#![allow(multiple_type_definitions)]` で許可していた 4 ファイル |
| `tests-location` | 0 | 0 | 0 | |
| `use-placement` | 0 | 0 | 0 | テストとベンチの 908 ファイルは対象外。対象の 1,781 ファイルで 0 件 |
| `ambiguous-suffix` | 4 | 4 | 0 | |
| `rustdoc` | 64 | 61 | 3 | `cfg(feature = "compression")` で宣言されたファイル 1 つ |
| `module-wiring` | 49 | 44 | 5 | 2 件は旧コードが `#![allow(no_parent_reexport)]` で許可。3 件は `cfg(feature = "compression")` の下 |
| `port-adaptor-boundary` | 0 | 0 | 0 | |
| `cfg-std-forbid` | 7 | 1 | 6 | 6 件とも旧コードが `#[allow(cfg_std_forbid)]` で許可 |
| 合計 | 132 | 114 | 18 | |

読み方は次のとおりである。

- 旧 CI は lib ターゲットだけを lint の対象にしていた。旧 `scripts/ci-check.sh` の dylint の箇所に「既定の `cargo dylint` は cargo check の既定ターゲット（lib のみ）で走るため、`#[cfg(test)]` モジュール（兄弟 `tests.rs` を含む）はどの lint からも visit されない」とある。テスト側のパスの 114 件は、旧 lint が見ていなかったコードにある。
- それ以外の 18 件のうち 12 件は、旧コードが属性で明示的に許可していた箇所である。新チェッカーは `#[allow]` 属性を読まないので報告する。
- 残る 6 件は `compression` フィーチャの下にある。このフィーチャは既定で無効なので、既定のビルドではコンパイルされない。旧 CI がこのフィーチャを有効にして lint を走らせたかどうかは確かめていない。
- 旧 CI が検査していたコードで、上のどれにも当てはまらない違反は 0 件である。

再現の手順は次のとおりである。

```sh
git clone https://github.com/j5ik2o/fraktor-rs.git && cd fraktor-rs && git checkout fea328f
<repo>/tools/syn-check/target/release/syn-check --layout legacy modules \
  | python3 <repo>/tools/syn-check/scripts/corpus_breakdown.py
```

「それ以外」の 18 件が旧コードの `#[allow]` とフィーチャのどちらに当たるかは、該当行を読んで分類した。

### verify_green との連動

`ledger/tools/verify_green.py` の `syn_checker` ゲートが、対象クレートのディレクトリに対してこのチェッカーを実行する。`python3 ledger/tools/verify_green_test.py` が、スタブのワークスペースで 3 通りを確かめる。

| 場合 | `syn_checker` | `all_pass` |
|---|---|---|
| 違反の無いクレート | pass | true |
| 公開型が 2 つあるクレート（test、clippy、fmt は pass） | fail | false |
| `tools/syn-check` が無い配置 | not_installed | true |

ゲートは `cargo run --release --locked` でチェッカーを起動する。最初の 1 回はチェッカー自体のビルドが走る。

### 実行時間

旧コーパスの 2,689 ファイルに全 10 ルールを走らせて、1.00 秒から 1.12 秒だった（release ビルド、5 回計測、Apple M4 Pro、wall clock）。同じコーパスでスパイク（パースと 3 ルール）は 0.76 秒から 0.78 秒なので、時間の大半は syn のパースである。処理は 1 スレッドで、並列化はしていない。

チェッカー自体のビルドは、何も無い状態から 12.5 秒だった（release、依存のダウンロードを除く）。

## 限界

syn は構文だけを見る。次のものは見えない。

- 型情報。型に依存する判定は作れない。
- マクロ展開後の姿。マクロが生成するアイテムは検査されない。マクロ呼び出しの引数の中も見ない。
- 名前解決。別名の再エクスポートを経由した利用は追えない。cfg-std-forbid は、`pub use std::sync::Arc as Shared;` を別のモジュールから import する形を検出できない。`use` 以外の位置の `std::` パスも見ない（旧 lint も同じ）。
- cfg の評価。cfg で外れるコードも検査する。旧 lint は、コンパイルされたコードだけを見ていた。旧コーパスでの件数の差は、ほぼすべてここから来る。

ルールごとの限界は、各移植メモの「既知の限界」にある。

## 既知の設計メモ・残課題

以下は実装上の前提および残っている論点である。

### 全体

1. **CLI の形。** 位置引数でパスを取り、JSON を標準出力に出し、違反があれば 1 で終わる（警告だけなら 0）。パースできないファイルも 1 にした。検証できないファイルを合格にしないためである。
2. **抑制の形。** 抑制の手段は無い（#1044 で消した）。`syn-check:` のコメントは違反になる。ディレクトリ単位やクレート単位の除外設定も入れていない。
3. **旧 `#[allow]` 属性を読まないこと。** 旧コードを新チェッカーに通すと、属性で許可されていた箇所が違反になる（旧コーパスで 12 件）。fraktor-rs は旧コードを持ち込まないので、影響は無い。
4. **cfg で外れるコードも検査すること。** テスト、ベンチ、無効なフィーチャの下のコードも検査する。旧 CI より範囲が広い。ルールごとの扱いは次のとおりである。
   - type-per-file と ambiguous-suffix は、旧実装がテスト側のパスを除外しているので、そのまま除外する。
   - cfg-std-forbid は、旧実装が `cfg(test)` を例外にしているので、`#[cfg(test)]` で宣言されたファイルも例外にした。
   - module-wiring は、`cfg(test)` だけの子モジュールを末端判定で数えない。
   - use-placement は、テスト、ベンチ、example のファイルを対象外にした（`tests/`、`benches/`、`examples/` の下と、`tests.rs`、`*_test.rs`、`*_tests.rs`）。旧実装に除外は無いが、旧 CI がそのファイルを検査していなかったので、実効の挙動に合わせた（2026-11-11 の決定）。対象のファイルにある `#[cfg(test)]` のコードと、`tests/ui/` の下は対象のままである。
   - rustdoc と module-wiring の宣言の判定は、旧実装に除外が無いので、テストコードにも適用する。
5. **ng の配置。** kernel（`crates/*/src/kernel.rs`・`src/kernel/**`）および adaptor（`crates/*/src/adaptor.rs`・`src/adaptor/**`）の規約に基づき、現行ワークスペース（`crates/`）に対して適用する。
6. **verify_green の起動方法。** `cargo run --release --locked` で起動し、対象は `cargo metadata` で引いたクレートのディレクトリである。

### ルール別メモ

詳細は各移植メモ（`notes/<ルール>.md`）を参照。

| ルール | 補足・既知の近似 |
|---|---|
| `mod-file` | `tests/common/mod.rs` を含め `mod.rs` は禁止 |
| `module-examples` | `crates/<crate>/examples/` を禁止し、ワークスペース直下の `examples/`（`fraktor-examples`）へ誘導 |
| `tests-location` | sibling `*_test.rs` 規約を適用。本番ファイル内の `#[test]` / `mod tests` を禁止 |
| `use-placement` | テストコード除外（2026-11-11 決定済み） |
| `ambiguous-suffix` | 大文字で始まる名前だけのパターンをパスとみなす近似 |
| `rustdoc` | テキスト走査の近似（doc コメント内の日本語と `ignore` フェンスを検査） |
| `module-wiring` | クレートのルートを判定する近似。`#[cfg_attr(..., path = "...")]` を `#[path]` とみなす |
| `port-adaptor-boundary` | adaptor 公開 struct による kernel 具象 API 保持を禁止 |
| `cfg-std-forbid` | kernel 全体で `std` および `#[cfg(feature = "std")]` を禁止（`no_std` 強制済み） |

## 開発

```sh
cd tools/syn-check
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

- ルールは `src/rules/<ルール>.rs` に 1 つずつある。`Rule` トレイト（`src/rule.rs`）を実装し、`src/rules.rs` の一覧に足す。
- 旧 UI テストとの照合は `tests/legacy_ui/` にある。フィクスチャを変えたら、`SYN_CHECK_BLESS=1 cargo test --test legacy_ui` で `RESULTS.md` と `SUMMARY.md` を作り直す。
- 旧 UI が覆わない分岐のテストは `tests/<ルール>.rs` と `tests/ui/synthetic/<ルール>/` にある。
- このクレートは独立したワークスペースである。ライブラリのワークスペースには入れない。
