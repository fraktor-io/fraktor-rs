# #950（#931 S10）：kernel の crate を分ける順（ask 以外）

状態：A2 はオーナーが承認した（オーナー承認、公開の仕様）。S10-3 の本物のブランチは `j5ik2o/issue-950-s10-3-split`（末尾の節）。`fraktor_actor::library_extension!` の旧パスはオーナーが承認し、規則の変更は #1102 で main（9e53237c0）に入った。

元の状態：案。ask の固有メソッド6つと型9つの移動、実時間の期限の口（A2）は、オーナー承認 のオーナーの判断を待つ。ここでは、それ以外の移動の順と、判断が要る点を並べる。

## 前提

- kernel の crate を本当に分ける（`src/kernel` を `crates/fraktor-actor-kernel` へ動かす）のは、ask の固有メソッドの移動と同じ PR でないと組めない。バンドルの adaptor が、kernel の型（`ActorRef`、`ActorSelection`）に固有メソッドを足しているためである。
- だから、分ける前に、ask に依らない下ごしらえを、別の PR として先に入れる。

## 段の順

### S10-1（この PR）：kernel のソースを単独で組んで試験する（#964、#1021）

- `tools/kernel-source-tests`（T1'）、`tools/kernel-test-host`、`kernel-no-std` のジョブ、manifest の一致の検査。kernel のソースが、バンドルの根なしで組めることを、ここで常に確かめる。

### S10-2：kernel のソースから、バンドルの根に頼る所を消す（ask に依らない）

1. `library_extension!` を、`linkme` の macro に直に展開する形にする（#1044 の試作 C1、`probe/1044-linkme-slice-macro`）。kernel のソースは `$crate::linkme` を使わなくなり、バンドルの `lib.rs:16` の `pub use linkme` と、その抑制を消せる。最後の抑制なので、抑制を禁止する検出（`j5ik2o/issue-1044-suppression-ban`）を同じ PR に同梱する（抑制の撤去の段取りのとおり）。外の crate での登録と収集、誤った要素の型の拒否、対応するリンカ、linkme の固定を上げたときの対照を示してから採否を決める。
2. 型名を書き込んだ文字列を消す。`kernel/dispatch/system_message.rs` の `"fraktor_actor::kernel::dispatch::system_message::Create"` などは、crate が変わると実際の型名と食い違う。`core::any::type_name` から作るか、crate の名前を含めない形にする（表示が変わるなら `docs/migration.md`）。
3. kernel のソースの doc の例（`use fraktor_actor::kernel::…`）は、S10-3 で crate の名前と一緒に直す。

### S10-3：kernel の crate を分ける（ask の判断の後）

1. `crates/fraktor-actor-kernel` を作り、`src/kernel.rs` と `src/kernel/**` を `git mv` で動かす。crate の根は `pub mod kernel;`（設計 D5。型のパスは `fraktor_actor_kernel::kernel::<module>::<型>`）。
2. cfg `fraktor_blocking_api` を、kernel の crate の feature `blocking-api` に置き換える。バンドルの `std` が `fraktor-actor-kernel/blocking-api` を有効にし、バンドルの `build.rs` から cfg を出す2行を消す（S7 の案 α の、S10 での形）。
3. `test-support` は、バンドルの `test-support` が `fraktor-actor-kernel/test-support` を有効にする。
4. バンドルの `fraktor_actor::kernel::…` のパスを保つ（判断が要る。下の表の1）。
5. ask の固有メソッド6つと型9つを kernel の crate に移す（の判断の形で）。
6. ~~`tools/kernel-source-tests` の `[lib] path` を `crates/fraktor-actor-kernel/src/lib.rs` に向け、`#[path]` のインラインのモジュールを消す~~。kernel の crate の根は試験用の host を名指せないので、kernel-source-tests は自分の小さな根を保ち、`#[path]` の先を kernel の crate のソースにする（coordinator の決定。下の「試験と計測の前と後」）。root の kernel の crate は、試験用の host を dev 依存に置かない（links の衝突。#1021 の補足）。
7. 依存の向きの検査（`scripts/check_crate_dependencies.py`）に kernel を足す。kernel は port だけに依存する（normal、dev、build）。adaptor-std は kernel を知らない。
8. パスを書いたもの（設計 §9.5）：ライセンスの線引きの一覧（`issue-206-file-origin.tsv`）、動かした試験の対応表（`[fraktor_actor]::kernel::` → `[fraktor_actor_kernel]::kernel::`）、CI の cargo-mutants の対象のパス、`scripts/issue-263/irq-model` の `#[path]`、`check_fast_gates` などのパス。

## 判断が要る点

| # | 点 | 案 | 判断する人 |
|:--|:--|:--|:--|
| 1 | `fraktor_actor::kernel::…` のパスを保つ方法 | バンドルの `lib.rs` の `pub use fraktor_actor_kernel::kernel;`（別の crate からの再公開1件。module-wiring の例外） | オーナー（再公開は利用者向けの機能。後で決める方針との関係） |
| 2 | port の再公開の17件の置き場所 | 17件のファイルは kernel の crate に移る。一覧の「再公開する crate」を `fraktor-actor` から `fraktor-actor-kernel` に変える（件数、名前、出所は変えない） | 例外の一覧の変更なので、許可が要る |
| 3 | `TerminationWaitError` の1件 | 出所が `crate::kernel::actor_system::TerminationWaitError` から `fraktor_actor_kernel::kernel::actor_system::TerminationWaitError` に変わる（別の crate からの再公開になる） | 例外の一覧の変更なので、許可が要る |
| 4 | ask の9つの型と6つのメソッド | S10 の固定案（`issue-931-s10-proposals.md`）の3と9 | オーナー承認 |
| 5 | 型の表示の変化 | kernel のすべての型の名前が `fraktor_actor::kernel::…` から `fraktor_actor_kernel::kernel::…` に変わる。dead letter の行やログの型名に出る | `docs/migration.md` に書く。表示を保つ方法は無い（定義の crate の名前が出る） |

- 5 は、ask の9つの型だけでなく、kernel のすべての型に及ぶ。`kernel::util` を解いたときと同じ種類の変化で、外部のフィルターに影響する。S10-3 の前に、オーナーに上げる。

## S10-2 の証跡（向け）

S10-2 のブランチ `j5ik2o/issue-950-s10-2`。C1 は 872e4adf2、抑制の禁止は 9674511c5（#995 と合わせた）、372439404、efa56586a、adeb4e06b。

### C1：linkme の隠れた公開パスの廃止

- バンドルの `lib.rs` の `#[doc(hidden)] pub use linkme;` と、その抑制（`lib.rs:16`、crates の最後の抑制）を消した。`tools/kernel-source-tests/src/lib.rs` の同じ再公開も消した。
- 外の crate で `use fraktor_actor::linkme as _;` と書くと、`error[E0432]: unresolved import fraktor_actor::linkme` で落ちる（対照 fa4c13c84、`cargo check -p fraktor-testkit --tests`、終了値 101）。
- 残る隠れた名前：linkme が列の宣言で作る `#[macro_export]` の macro（`fraktor_actor::_linkme_macro_LIBRARY_EXTENSIONS`）と、その別名 `fraktor_actor::kernel::extension::LIBRARY_EXTENSIONS!`。どちらも `#[doc(hidden)]` で、今の main にもある。S10-3 の後は kernel の crate の根に移る。

### 外の crate からの登録・収集・誤った型の拒否

| 確かめたこと | 版 | 結果 |
|:--|:--|:--|
| linkme に依存しない外の crate（`fraktor-testkit`）からの登録が、新しい系に届く（macOS） | 872e4adf2 | `cargo test -p fraktor-testkit --test library_extension_from_another_crate_test` 1 passed |
| 同じ（Linux） | — | ブランチの CI の check（testkit の試験を含む）で確かめる。S9 の台帳の直しを取り込んだ後に流す |
| Windows | 851393081 | windows のジョブ（run 47369002519）は、C1 を含む `fraktor-actor` を clippy で組んで通った。外の crate からの登録を走らせる試験は、Windows の CI に無い（未測） |
| kernel の中の登録の試験 | 872e4adf2 | `--lib extension` 11 passed、`--test extension_spec` 6 passed、kernel-source-tests の `extension` 11 passed |
| 誤った型を登録する（`library_extension!(42u32)`） | e4c6ac9cc（対照） | `error[E0277]: the trait bound u32: ExtensionId is not satisfied`、終了値 101 |
| 列の要素の型を変える（`[LibraryExtension]` を `[u32]`） | d10ab371b（対照） | `build.rs` がリンカの台本を作るために宣言の文字列 `: [LibraryExtension];` を読むので、build script が panic して落ちる（終了値 101）。`library_extension.rs` の `const _` の照合は、その後ろの2つ目の守り |
| 隠れた macro を手で呼んで、`u32` の要素を積む | b74ad34df（対照） | コンパイルは通る（`cargo check -p fraktor-testkit --tests` の終了値 0）。実行では、系の開始が `LibraryExtensionsUnreadable: a link-time extension registration holds no mark` で拒み、どの登録も走らない（`cargo test -p fraktor-testkit --test library_extension_from_another_crate_test`、macOS、1 failed）。下の「既知の限界」 |

#### 既知の限界：誤った型の要素をコンパイルで拒めない

S10-2 では閉じられない。理由は2つある。

1. 隠れた macro（`_linkme_macro_LIBRARY_EXTENSIONS`）は、linkme が列の宣言から `#[macro_export]` で作る。展開の中身は linkme が決め、fraktor の側から、積む値の型を縛る検査を足せない。宣言の可視性を下げても、`#[macro_export]` の macro は crate の根に公開される。
2. macro を使わなくても、どの crate も `#[link_section = "linkme_LIBRARY_EXTENSIONS"]`（Mach-O ではハッシュの名前）と `#[used]` を付けた `static` を書けば、同じ節に何でも積める。節の名前はリンクの単位で共有される文字列で、Rust の型の検査は届かない。

これは今の main と同じ性質で、C1 で生じたものではない。今の main では、外の crate が linkme の属性（`#[distributed_slice(...)]`）を使えば linkme の型の照合が効くが、上の2つの道は同じく開いている。

実行の時点の守りはある。系の開始は、どの登録を走らせるより前に、すべての要素の印（`FRAKTOR_MARK` か `LIBRARY_MARK`）を読み、印の無い要素があれば `LibraryExtensionsUnreadable` で拒む（`library_extension.rs` の `verify`）。対照 b74ad34df では、この拒否が出た。ただし、わざと印の値を書いた要素は通る。また、要素の大きさが違うと、列の区切りがずれた読みになる。印の照合は、誤りを見つける守りで、型の保証ではない。

`library_extension!` が要素の型として書く `$crate::kernel::extension::LibraryExtension` を、macro の中で別の型に書き換える変更は、型の照合では捕まらない（linkme の属性の照合を通らないため）。macro の本体の変更はレビューで止める。

### リンカと固定の版への結合

- C1 は、linkme の属性と、列の宣言で linkme が作る macro の間の受け渡し（`#![linkme_macro = ..]`、linkme-impl 0.3.38 の `element.rs:225-226` と `declaration.rs:323-341`）に結びつく。公開の API ではないので、0.3 の範囲の版の上げで変わりうる。そのため、`fraktor-actor` と `tools/kernel-source-tests` の linkme を `=0.3.38` に固定した。リポジトリの Cargo.lock は、どれも 0.3.38 である。
- 節の置き場所は、linkme の属性の展開と同じ macro が決めるので、リンカごとの違いは今と同じである。851393081 のブランチの CI で、windows（run 47369002519）、embedded-link-check（47369008219、`-Tfraktor-ext.x` でフラッシュに置かれる）、execution-host-link-check（47369015120、ubuntu と macOS）が通った。
- 版を上げるときは、固定を外す変更そのものを対照にし、testkit の外の crate からの登録の試験と、上の3つのジョブを流す。今回は版を上げる対照は流していない（未測）。

### 先に変わる診断の文字列

- eabd0cedb で、`SystemMessage::class_name` の文字列（dead letter の行の `[...]`、マーカー `pekkoMessageClass`）を、書き込んだ `"fraktor_actor::kernel::dispatch::system_message::Create"` などから `concat!(module_path!(), "::Create")` に変えた。今のバンドルでは `module_path!()` が `fraktor_actor::kernel::dispatch::system_message` なので、同じ文字列で、変化は無い。eabd0cedb で、文字列を書き込んだままの期待値の試験（`dead_letter_listener_test.rs` の Create と Resume の行）が 10 passed した。
- 文字列が変わるのは S10-3 で、`fraktor_actor_kernel::kernel::dispatch::system_message::Create` になる（下の「型名の表示」の表）。
- e8439f098 で、試験の期待値を `core::any::type_name::<SystemMessage>()` から作る形にした。kernel-source-tests では module path が `kernel_source_tests::bundle_source::kernel::...` になるため。

## S10-3 の固定（承認の後）

上の「判断が要る点」の1〜5は、次の裁定で決まった。以下の節は、その裁定に合わせた S10-3 の対象と手順である。

## 裁定（2026-12-05）

| 裁定 | 中身 | 出所 |
|:--|:--|:--|
| ask の9つの型 | 旧い `fraktor_actor::adaptor::<型>` を、バンドルの `src/adaptor.rs` のトップレベルで再公開する。`AskFuture`、`AskError`、`StatusAskFuture`、`StatusAskError`、`StatusReply`、`StatusReplyAck`、`ErrorMessage` は `fraktor_actor_kernel::kernel::pattern` から、`ResolveOneFuture`、`ActorNotFound` は `fraktor_actor_kernel::kernel::actor` から。型名の表示の変更も承認 | オーナー承認 |
| S10-3 の本体 | 固定案 d09c13e9f のとおり。承認の範囲は、下の「対象」の表の4つ（バンドルの根の `kernel` 1件、port の17件の再公開する crate、`TerminationWaitError` の定義元、移す型の型名の表示） | オーナー承認 |
| 守ること | 既存の公開名と、std の有無による公開の条件を保つ。内部は定義元を参照する。adaptor-std の10件の承認先を保つ。承認の範囲のほかに、利用者向けの再公開を足さない。syn-check の allow は使わない | 同上 |
| 未決 | 期限の API（A2） のリンクの対照と、公開の契約の判断を待つ | 同上 |

### A2 と分割の順

A2 を後に回したまま、crate を分けることはできない。ask の固有メソッド（`adaptor/ask_future.rs:119` の `ActorRef`、`:146` の `ActorSelection`、`status_ask_future.rs:30`、`resolve_one_future.rs:64`）は、分けた時点で kernel の crate に移す必要がある（別の crate の型に固有メソッドは足せない）。これらは、バンドルの実時間の時計 `ASK_TIMER`（`ask_future.rs:39-43`）を kernel の protocol に渡しているが、kernel の crate からはバンドルの時計を名指せない。

そのため、次の順にする（運用承認）。

1. A2 に依らないもの：内部の参照を定義元に直す。syn-check の規則の変更と対照。型名の旧と新の表。`docs/migration.md` と `CHANGELOG.md` の下書き。
2. A2 の試作（S10-2 の上の別の列） のリンクの対照を、ブランチの CI（`execution-host-link-check`）で流す。公開の契約が決まるまで PR は出さない。
3. crate の分割は 2 の上に積む。
4. PR の順：S10-1、S10-2（抑制の禁止を同梱）、syn-check の規則の PR、S10-3 の crates の PR。抑制の禁止が入ると、規則を緩める変更は crates と同じ PR に入れられないため（#1044 の「この仕組みの代償」）。

## 対象（固定）

パスは repo の根から。`A/` は `crates/fraktor-actor/src`、`K/` は分けた後の `crates/fraktor-actor-kernel/src`、`P/` は `crates/fraktor-actor-port/src`、`S/` は `crates/fraktor-actor-adaptor-std/src`。行番号は e8439f098 の時点。

### バンドルの根の `kernel`（1件）

| 公開名 | 今 | 分けた後 | feature |
|:--|:--|:--|:--|
| `fraktor_actor::kernel` | `A/lib.rs:14` `pub mod kernel;`（モジュールそのもの） | `A/lib.rs` `pub use fraktor_actor_kernel::kernel;`。定義元は `K/lib.rs` の `pub mod kernel;` | 無し（std の有無によらず公開） |

同じ形の先行例が、`tools/execution-host-link-check/single-definer/middle/src/lib.rs:10` の `pub use fraktor_actor::kernel;` にある。

### port の17件（再公開する crate を kernel の crate に移す）

17件のファイルは、`git mv` で kernel の crate に移る。公開名、定義元、一覧の相対パス（`src/kernel/...`）は変えない。変わるのは、再公開する crate（`fraktor-actor` から `fraktor-actor-kernel`）だけである。利用者は、今と同じく `fraktor_actor::kernel::...` で使え（根の `kernel` の再公開を通る）、`fraktor_actor_kernel::kernel::...` でも使える。

| # | 公開名（今） | 再公開の行（今 → 分けた後） | 定義元（P/） | feature |
|:--|:--|:--|:--|:--|
| 1 | `fraktor_actor::kernel::Clock` | `A/kernel.rs:20` → `K/kernel.rs` | `time.rs:31` trait | 無し |
| 2 | `…::kernel::actor::DeadLetterJob` | `A/kernel/actor.rs:99` | `dead_letter.rs:23` type alias | 無し |
| 3 | `…::kernel::actor::DeadLetterTrampoline` | `A/kernel/actor.rs:100` | `dead_letter.rs:32` trait | 無し |
| 4 | `…::kernel::dispatch::WakeSignal` | `A/kernel/dispatch.rs:52` | `dispatch.rs:28` trait | 無し |
| 5 | `…::kernel::io::dns::HostDnsConfiguration` | `A/kernel/io/dns.rs:27` | `dns/host_dns_configuration.rs:43` trait | 無し |
| 6 | `…::kernel::io::dns::NameserverAddressError` | `A/kernel/io/dns.rs:28` | `dns/nameserver_address_error.rs:41` enum | 無し |
| 7 | `…::kernel::io::dns::ResolvConf` | `A/kernel/io/dns.rs:29` | `dns/resolv_conf.rs:30` struct | 無し |
| 8 | `…::kernel::io::dns::ResolvConfParseError` | `A/kernel/io/dns.rs:30` | `dns/resolv_conf_parse_error.rs:26` enum | 無し |
| 9 | `…::kernel::io::dns::ResolvConfParser` | `A/kernel/io/dns.rs:31` | `dns/resolv_conf_parser.rs:38` struct | 無し |
| 10 | `…::kernel::io::dns::IdGenerationError` | `A/kernel/io/dns.rs:32` | `id/id_generation_error.rs:30` enum | 無し |
| 11 | `…::kernel::io::dns::IdGenerator` | `A/kernel/io/dns.rs:33` | `id/id_generator.rs:32` trait | 無し |
| 12 | `…::kernel::io::dns::IdGeneratorPolicy` | `A/kernel/io/dns.rs:34` | `id/id_generator_policy.rs:31` enum | 無し |
| 13 | `…::kernel::scheduler::TickOutcome` | `A/kernel/scheduler.rs:34-38` | `scheduler/tick_outcome.rs:23` enum | `test-support` のときだけ `pub`（`#[doc(hidden)]`）、ほかは `pub(crate)`。分けた後は kernel の crate の `test-support` になり、バンドルの `test-support` が `fraktor-actor-kernel/test-support` を有効にする |
| 14 | `…::kernel::supervision::FailureCatcher` | `A/kernel/supervision.rs:29` | `supervision/failure_catcher.rs:30` trait | 無し |
| 15 | `…::kernel::supervision::RunOutcome` | `A/kernel/supervision.rs:30` | `supervision/run_outcome.rs:31` enum | 無し（`A/kernel/dispatch.rs:75` の `pub(crate) use run_outcome::RunOutcome` は kernel の別の型） |
| 16 | `…::kernel::sync::LockFactory` | `A/kernel/sync.rs:34` | `sync/lock_factory.rs:27` trait | 無し |
| 17 | `…::kernel::sync::RawLock` | `A/kernel/sync.rs:35` | `sync/raw_lock.rs:55` unsafe trait | 無し |

port の定義は動かないので、17件の型名の表示は変わらない（`fraktor_actor_port::...` のまま）。

### `TerminationWaitError`（1件、定義元が変わる）

| 公開名 | 再公開の行 | 定義元（今 → 分けた後） | feature |
|:--|:--|:--|:--|
| `fraktor_actor::adaptor::TerminationWaitError` | `A/adaptor.rs:26` `pub use crate::kernel::actor_system::TerminationWaitError;` → `pub use fraktor_actor_kernel::kernel::actor_system::TerminationWaitError;` | `A/kernel/actor_system/termination_wait_error.rs:36` → `K/kernel/actor_system/termination_wait_error.rs` | 再公開は `std`（`A/lib.rs:12-13` の adaptor）。定義は今 cfg `fraktor_blocking_api`（`A/build.rs` が `std` のときだけ出す）、分けた後は kernel の feature `blocking-api`。バンドルの `std` が `fraktor-actor-kernel/blocking-api` を有効にするので、`std` のときは再公開と定義がそろう |

### ask の9つの型（e38154）

| 公開名 | 定義元（分けた後） | feature |
|:--|:--|:--|
| `fraktor_actor::adaptor::AskFuture`、`AskError`、`StatusAskFuture`、`StatusAskError`、`StatusReply`、`StatusReplyAck`、`ErrorMessage` | `fraktor_actor_kernel::kernel::pattern::<型>` | 再公開は `std`。定義の feature は、固定案 §6 の表のとおり（`blocking-api` に依るものと依らないもの） |
| `fraktor_actor::adaptor::ResolveOneFuture`、`ActorNotFound` | `fraktor_actor_kernel::kernel::actor::<型>` | 同上 |

### adaptor-std の10件（変えない）

`A/adaptor.rs:20-24` の10件（`SystemHostDnsConfiguration`、`UnsupportedHostDnsPlatformError`、`RandomIdGenerator`、`UnsupportedIdGeneratorPolicyError`、`CondvarSignal`、`RevolverSchedulerDriver`、`SenderThreadTrampoline`、`StdLockFactory`、`SystemClock`、`UnwindCatcher`）は、バンドルの adaptor に残り、今の承認（S6b、#946）のまま通す。adaptor-std は kernel を知らない。

## syn-check の規則の変更（先に出す PR）

今の規則（`tools/syn-check/src/rules/module_wiring/port_reexport.rs`）は、再公開する crate を `REEXPORTING_CRATE = "fraktor-actor"` の1つに一括で絞っている。17件のファイルが kernel の crate に移ると、全部拒否される。

変える形：一覧ごとに、再公開してよい crate を持たせる。

| 一覧 | 再公開する crate | 出所 | 件数 |
|:--|:--|:--|:--|
| PORT | `fraktor-actor-kernel`（移る間は `fraktor-actor` も） | `fraktor_actor_port` | 17（変えない） |
| ADAPTOR_STD | `fraktor-actor` | `fraktor_actor_adaptor_std` | 10（変えない） |
| KERNEL_CRATE（新しい出所） | `fraktor-actor` | `fraktor_actor_kernel`。依存は `{path="../fraktor-actor-kernel"}`、`std` が `fraktor-actor-kernel/blocking-api` を有効にすること | 11（下の内訳） |
| KERNEL（同じ crate の `crate::kernel::...`） | `fraktor-actor` | — | 1（`TerminationWaitError`）。移る間だけ残し、分割の PR で消す |

KERNEL_CRATE の11件の内訳（規則の PR の 60be633b2、`port_reexport.rs` の `KERNEL_CRATE`）。どれも承認の範囲の中で、ほかは足していない。

| # | ファイル | 再公開する名前（出所） | 承認 |
|:--|:--|:--|:--|
| 1 | `src/lib.rs` | `kernel`（`fraktor_actor_kernel::kernel`） | e38169（バンドルの根の `kernel`） |
| 2 | `src/adaptor.rs` | `TerminationWaitError`（`fraktor_actor_kernel::kernel::actor_system`） | e38169（定義元の変更） |
| 3〜9 | `src/adaptor.rs` | `AskFuture`、`AskError`、`StatusAskFuture`、`StatusAskError`、`StatusReply`、`StatusReplyAck`、`ErrorMessage`（`fraktor_actor_kernel::kernel::pattern`） | e38154 |
| 10〜11 | `src/adaptor.rs` | `ResolveOneFuture`、`ActorNotFound`（`fraktor_actor_kernel::kernel::actor`） | e38154 |

`src/adaptor.rs` の分は10件で、ask の9型と `TerminationWaitError` である。11件目は `src/lib.rs` の根の `kernel` で、別のファイルの1件である。

- 移る間：規則の PR がマージされた時点の main は、まだ分けていない。規則の PR の CI は、新しい規則を今の crates に流すので、今の形（`fraktor-actor` が17件を再公開する）も通す必要がある。分割の PR の CI は、base の規則（「syn checker at the base」）でも通る必要があるので、分けた後の形も、規則の PR で通す。
- 分割の PR では、移る間の許可（PORT の `fraktor-actor`、KERNEL の1件）を消す。規則を厳しくする変更は、crates と同じ PR でよい（base の規則でも、この変更の規則でも通る）。

### 対照（同じ PR に入れる）

今の試験（`tools/syn-check/tests/module_wiring.rs` の12本、fixture 16組）に加え、次を足す。

| 対照 | 拒否するもの |
|:--|:--|
| 誤った crate | バンドルでも kernel でもない crate の、同じ相対パスのファイルが17件を再公開する。kernel の crate が adaptor-std の10件を再公開する。kernel の crate が `fraktor_actor_kernel::` を名指す |
| 誤った名前 | `fraktor_actor_kernel::kernel::pattern` の、9件のほかの名前（例：`AskHandle`）。`fraktor_actor_kernel::kernel` のほかのモジュール（例：`fraktor_actor_kernel::kernel::actor`）を根で再公開する |
| 誤った出所 | `ResolveOneFuture` を `pattern` から、`AskFuture` を `actor` から再公開する。`TerminationWaitError` を別のモジュールから |
| 許可外の再公開 | 一覧に無い `fraktor_actor_kernel` の型を `src/adaptor.rs` で再公開する。別名（`as`）、ワイルドカード、インラインのモジュールの中、関数本体の中 |
| 依存の形 | kernel の依存が registry の版、`package =` の付け替え、`optional = true`、`std` が `blocking-api` を有効にしない、`[dev-dependencies]` にだけある、2つの表に重ねて宣言 |

棚卸しで、今の規則に試験の無い拒否の場合が9つ見つかった（再公開する crate の名前、依存の表の違い、宣言の重複、依存の値の追加のキー、adaptor-std の `members`、port の optional、KERNEL の一覧が manifest を読まないこと、`pub(crate)` の形、別の feature の `dep:`）。このうち、再公開する crate の名前と、依存の表・重複は、この PR で足す。

## 内部の参照を定義元に直す（A2 に依らない）

再公開のパスを通る内部の参照が、約80行ある（`kernel/**` の `use crate::kernel::sync::LockFactory` など、`super::` で再公開を指すもの、コード中の直書き）。バンドルに残るのは `A/adaptor/channel_boundary.rs:7`（`UnwindCatcher`）、`:8`（`WakeSignal`）、`:11`（`FailureCatcher`）の3行である。すべて `fraktor_actor_port::...`、`fraktor_actor_adaptor_std::...` の定義元に直す。

## 型名の表示（移す型に限る）

port の定義は動かないので、表示が変わるのは、kernel の crate に移る型だけである。規則は「定義の crate の名前が前に付く」で、`fraktor_actor::kernel::` が `fraktor_actor_kernel::kernel::` に変わる。

| 型 | 今（実測） | 分けた後 | 出る所 |
|:--|:--|:--|:--|
| kernel のすべての型（例：`ByteString`） | `fraktor_actor::kernel::byte_string::byte_string_value::ByteString`（2f49791f4 の dead letter の行で実測） | `fraktor_actor_kernel::kernel::byte_string::byte_string_value::ByteString`（未測） | `type_name`、`Message::payload_type_name()`、dead letter の行、診断のログ |
| 系のメッセージの種類 | `fraktor_actor::kernel::dispatch::system_message::Create`（eabd0cedb で `module_path!()` から作る形にした。今のバンドルでは同じ文字列で、変化なし） | `fraktor_actor_kernel::kernel::dispatch::system_message::Create`（未測） | dead letter の行の `[...]`、マーカー `pekkoMessageClass` |
| `TerminationWaitError` | `fraktor_actor::kernel::actor_system::termination_wait_error::TerminationWaitError`（未測。規則からの読み） | `fraktor_actor_kernel::kernel::actor_system::termination_wait_error::TerminationWaitError`（未測） | `type_name`、`Debug` は `WaitTimedOut` のまま |
| ask の9つの型 | 固定案 §9 の実測（fb14591bf、`tests/ask_type_names.rs`） | `fraktor_actor_kernel::kernel::pattern::...`、`...::kernel::actor::...`（未測） | `type_name`、`payload_type_name`、dead letter の行 |

分けた版で、旧と新を実測して、この表の「未測」を埋める。`tests/ask_type_names.rs` と `tests/kernel_util_compatibility.rs` の期待値は、分割の PR で新しい名前に変わる（旧と新の差分がその PR に残る）。

## 試験と計測の前と後（S10-3、coordinator の決定）

分割の手順は `scripts/s10_3_split_kernel.py`（`--dry-run`、`--apply`）が行った。(1) のコミット 812fd683a は、62db6d662（main 9e53237c0 に載せ直した下ごしらえ）の木でこのスクリプトを `--apply` で流した結果である。(1) の続きのコミット 496cb648e（SYN-CHECK-FIXTURES の段）は、前の版の c7b3d925d を取り込み、#1102 の notes に合わせた。スクリプトとその試験は (1) を作るための段取りで、分割の PR の前に消した（62db6d662 で読める）。決定は次の4つである。

| 決定 | 中身 |
|:--|:--|
| kernel-source-tests の根 | `tools/kernel-source-tests/src/lib.rs` を保ち、`#[path = "kernel_src"] mod kernel_crate { pub mod kernel; }` で kernel の crate のソースに届く。`tools/kernel-source-tests/src/kernel_src` は、`../../../crates/fraktor-actor-kernel/src` を指す相対の symlink（git の mode 120000）で、分割のスクリプトが作る（下の(b)の cargo-mutants）。試験用の host（`kernel_test_host`）を名指すのはこの根だけで、製品のコードは名指さない。モジュールの名前は `bundle_source` から `kernel_crate` に変わる |
| 軌跡と spec の置き場所 | 変えない。kernel の試験の `include_str!` 24件は同じファイルを相対のパスで指し、MBT が開く `specs/<名前>.qnt` 29か所は、試験が走るディレクトリ `tools/kernel-source-tests` から `../../crates/fraktor-actor/specs/` を指す |
| 線引きの行 | `crates/fraktor-actor-kernel/src/lib.rs` に、バンドルの `src/lib.rs` と同じ行（自分で書いた、保留）を足す |
| kernel の crate の lib の試験 | `[lib] test = false`。doc の試験は残す。単体試験と MBT は kernel-source-tests（T1'）だけで流れる |

### (a) 実際に流れた kernel の試験：前と後

道具は `scripts/compare_test_runs.py` である。#950 で、別の job と step に移った試験を読み替える `place` の行（`docs/design/ci-branch-run.md`）と、1つの run の一覧を出す `list` を足した。対応表は分割のスクリプトが書いた `docs/design/issue-950-test-map.tsv` である（スクリプトは消した。表を以後どう保つかは決めていない）。

読むのは `gh run view <id> --log` の行で、job と step の欄の中の次の行である：`Running unittests src/lib.rs (…/fraktor_actor-<hash>)`、`Running unittests src/lib.rs (…/kernel_source_tests-<hash>)`、`Doc-tests fraktor_actor`、`Doc-tests fraktor_actor_kernel`、`running N tests`、`test <名前> ... ok|ignored|FAILED`、`test result: …`。

| # | 前（job / step / バイナリ::名前） | 組み立て | 後 |
|:--|:--|:--|:--|
| 1 | `check` / `cargo test` / `unittests src/lib.rs [fraktor_actor]::kernel::*` | `cargo test --workspace`。バンドルの `std`（blocking の cfg が付く）と、testkit の依存がそろえる `test-support` | `kernel-no-std` / `kernel unit tests with the blocking waits (#950)` / `unittests src/lib.rs [kernel_source_tests]::kernel_crate::kernel::*`。`--features test-support,blocking-api`（`place` の行） |
| 2 | `quint (mbt)` / `quint-connect MBT` / `unittests src/lib.rs [fraktor_actor]::kernel::*_mbt_test::*`（`--ignored`） | 1と同じ | 同じ step / `unittests src/lib.rs [kernel_source_tests]::kernel_crate::kernel::*`。`--features test-support,blocking-api _mbt_test:: -- --ignored`（`place` の行）。バンドルの行は、adaptor の ask の MBT が A2 で動くまで残す |
| 3 | `kernel-no-std` / `kernel unit tests without std (#964)` / `unittests src/lib.rs [kernel_source_tests]::bundle_source::kernel::*` | `--features test-support`（blocking なし） | 同じ step、同じ組み立て / `…::kernel_crate::kernel::*`（`ran` の行） |
| 4 | `check` / `cargo test` / `doc [fraktor_actor]::crates/fraktor-actor/src/kernel*` | `cargo test --workspace` | 同じ step / `doc [fraktor_actor_kernel]::crates/fraktor-actor-kernel/src/kernel*`（`ran` の行） |

- 後の組み立ては、前の組み立ての feature を含む（`test-support` と blocking）。kernel の試験に、`not(feature = "test-support")` や `feature = "std"` で組まれる試験は無い（`git grep`）。だから後の名前の集まりは、前より小さくならない見込みである。確かめるのは次の比べである。
- 前の一覧（今の CI の出力から）：main の run 47374193404（f6212effa、push、成功）を `python3 scripts/compare_test_runs.py list --run 47374193404 --select 'unittests src/lib.rs [fraktor_actor]::kernel::' --select 'doc [fraktor_actor]::crates/fraktor-actor/src/kernel' --select 'unittests src/lib.rs [kernel_source_tests]::'` で読んだ数：1は 1008（ok 929、ignored 79）、2は 79（ok）、4は 9、3は 0（この main には S10-1 の `kernel-no-std` の job がまだ無い）。この main は `kernel::util` を解く前で、名前の形も分割の基と違う。
- ブランチの CI で測った（coordinator、2026-12-05）。
  - 単体試験（1）：main 8b4f9a0bd（run 47390371286、job `check`）の `[fraktor_actor]::kernel::` は 1002。試作の `kernel-no-std` の blocking の step（run 47388114562、試験用の host の直しの前）は 996。差は「無くなった」8と「増えた」2で、10件とも基のずれである。無くなった8（例：`receive_timeout_child_stop_mbt`、`a_callback_stops_an_unwatched_sibling_once`、`guardian_non_cell_watch_and_function_ref_watch_wait_for_termination`、`death_watch_replay_rejects_the_broken_modes_as_named`）は試作のソースに無く main にある。増えた2は main が名前を変えた旧い名前である。分割で落ちた試験は無い。
  - 試験用の host の直し（43c698cb7）の後、試作の blocking の step は、ローカルの macOS で 923 passed、0 failed、73 ignored。
  - MBT（2）：main の kernel の MBT は 79。試作（run 47391484080、kernel-source-tests の行を先に流した）は 73 passed。足りない6は、上と同じ基のずれの試験である。
- 正の前と後は、S10-3 を今の main の上に組み直してから、もう一度取る。前は分割の PR の基で `jobs=all` を流したブランチの run、後は分割の PR の run。`python3 scripts/compare_test_runs.py runs --before-run <基の run> --after-run <分割の run> --map docs/design/issue-950-test-map.tsv` で、`MISSING` と `CHANGED` が 0 であること。

### (b) 被覆の2つの job と cargo-mutants が測るもの：前と後

| job | 前 | 後 |
|:--|:--|:--|
| `fsm-timer-scan-coverage` | バイナリ：`cargo test -p fraktor-actor --lib --features test-support --no-run` の `fraktor_actor`（`std` で blocking も付く）。試験：`kernel::executor::executor_value::tests::` の3つ（`cancelling_an_absent_state_timer_needs_no_scan`、`cancelling_the_ordinary_state_slot_needs_no_scan`、`cancelling_the_latest_extra_state_timer_only_considers_local_state_reservations`）を `--exact` で、group（none、peer-state、own-named、peer-named）と大きさ（1000、2000）と、setup と cancel の2つの mode で流す。測る所：`crates/fraktor-actor/src/kernel/executor/executor_value.rs` の `cancel_fsm_state_timer` と `remove_fsm_timer` の入口、`fsm_timers` の走査と引き当ての実行の数。期待値は 0、0、3。run 47374193404 では「row processing」の行が42 | バイナリ：`cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support,blocking-api --no-run` の `kernel_source_tests`。試験：同じ3つを `kernel_crate::kernel::executor::executor_value::tests::` で。group、大きさ、mode、2つのメソッド、期待値は同じ。測るファイル：`crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs`（`#[path]` で組んだ同じファイル。llvm-cov のファイル名は `resolve()` で比べる） |
| `condition-one-coverage` | バイナリ：`cargo test -p fraktor-actor --lib --no-run` の `fraktor_actor`（`std`、testkit がそろえる `test-support`）。試験：`kernel::tests::ownership::` の6つ（`s1_queued_messages_hold_only_their_sender`、`s3_a_send_to_itself_under_run_one_releases_its_handles`、`testkit_a_send_that_wins_the_reservation_releases_its_run`、`s4_two_actors_that_answer_each_other_release_their_handles`、`refused_a_send_to_a_stopped_actor_releases_its_handles`、`refused_with_the_default_listener_queues_its_dead_letters`）を、1000 と 2000 のメッセージで。測る所：`crates/fraktor-actor/src/kernel` の `actor_ref/actor_ref_value.rs`、`actor_ref/endpoint.rs`、`dispatch/mailbox.rs`、`sync/lock_cell.rs` の clone と walk back の場所（paths、mailbox_endpoints、boundary_endpoints、routed_endpoints、runs、upgrades、locks）。1メッセージあたりの数を期待値と比べる | バイナリ：fsm と同じ `kernel_source_tests`（`--features test-support,blocking-api`）。試験：同じ6つを `kernel_crate::kernel::tests::ownership::` で。測るファイルは `crates/fraktor-actor-kernel/src/kernel` の同じ4つ。種類、メッセージの数、期待値は同じ |
| `cargo-mutants`（`jobs=cargo-mutants` のときだけ） | 木：root の workspace。`-p fraktor-actor --test-package fraktor-actor --features std`（`--lib`）。変える所：`-f crates/fraktor-actor/src/kernel/frequency_sketch/counter_matrix.rs` の関数。流す試験：lib の試験のうち `kernel::frequency_sketch::` を含む名前。`--in-place`、timeout 75、build timeout 480 | 木：`--dir tools/kernel-source-tests`、`--no-default-features --features test-support,blocking-api`（`--lib`）。変える所：`-f counter_matrix.rs`（区切りの無い glob はどのディレクトリの同じ名前にも当たる。repo に1つだけ）。木の中では `src/kernel_src/kernel/frequency_sketch/counter_matrix.rs` に見える。流す試験：`kernel::frequency_sketch::` を含む名前（`kernel_crate::kernel::frequency_sketch::…` に当たる）。ほかの引数は同じ。終わりの `git diff --exit-code` に `tools/kernel-source-tests` を足した |

- 3つとも、後の試験と測る行は前と同じで、feature は前を含む。変わるのは、試験を流す host（バンドルの std の host から `kernel-test-host`）と、名前の頭（`kernel_crate::`）である。
- cargo-mutants（ブランチの CI、coordinator が流した）：
  - 根を `#[path = "../../../crates/fraktor-actor-kernel/src"]` にすると、変異は0件だった（run 47388126866）。cargo-mutants は `#[path]` をパッケージのディレクトリの外へたどらない。
  - 根を、パッケージの中の symlink `src/kernel_src`（`../../../crates/fraktor-actor-kernel/src` を指す）と `#[path = "kernel_src"]` にすると、36件（34 caught、2 unviable）で、どれも `src/kernel_src/kernel/frequency_sketch/counter_matrix.rs` にあった（試作 67e16542d、run 47391923722）。
  - 分ける前のコード（S10-1 のブランチ、run 47395505406）も 36件（34 caught、2 unviable）で、`crates/fraktor-actor/src/kernel/frequency_sketch/counter_matrix.rs` にあった。symlink の形で、測る変異の集まりは前と同じである。分割のスクリプトはこの symlink を作る。
  - Windows の checkout では、git の symlink を symlink として置くのに `core.symlinks` が要る。CI の windows の job は、adaptor-std の試験と、fraktor-actor と adaptor-std の clippy だけを流し、kernel-source-tests も cargo-mutants も組まないので、影響を受けない。
- coverage の2つの job（分割の版で測った）：fsm-timer-scan-coverage は、main 8b4f9a0bd（run 47390371286）と分割の版（run 47399517381）で、42行の結果（試験、群、大きさ、メソッドごとの行の処理の数と期待）が、名前の接頭辞 `kernel_crate::` を除いて一致した。condition-one-coverage も、main と分割の版（run 47399522909）で、6つの試験の結果の行（経路、端点、run、upgrade、錠、Arc の複製、原子の操作の数）が一致した。試験用の host でも、測る対象と値は変わらない。

### (c) kernel の crate の doc の試験（host なし）

試作 `probe/950-s10-3-split` 57bcf0126（スクリプト fe9011e97、`[lib] test = false`、doc の試験は有効）で `cargo test -j 4 -p fraktor-actor-kernel --doc` を流した（macOS、終了値 0、11秒）。9つすべて通った。`no_run` は使っていない。

| doc の試験 | 結果 |
|:--|:--|
| `extension/library_extension.rs` の `library_extension`（177行、`fraktor_actor_kernel::library_extension!(MetricsId)` で登録する例） | ok（組み、リンクし、走った） |
| `actor/Logging/mdc_value.rs` の `MdcValue`（64行） | ok |
| `byte_string/byte_string_input_stream.rs` の `skip`（231行） | ok |
| 同（221行、compile fail） | ok |
| `extension/extension_startup.rs` の `ExtensionStartup`（39行、compile fail） | ok |
| `frequency_sketch/frequency_sketch_hasher.rs` の `FrequencySketchHasher`（49行、98行） | ok、ok |
| 同（74行、116行、compile fail） | ok、ok |

- `library_extension` の例は、型と登録を書くだけで、系を作らない。実行の host の記号を参照する関数がリンクに残らないので、host なしでリンクできたと読む。
- Linux でも 9 passed、host なし（run 47388132264、試作のジョブ `kernel-crate-probe`）。
- 前（バンドルの doc の試験）は、run 47374193404 で同じ9つだった（4の行）。

### (d) kernel の crate だけの clippy（分割の時に決めること）

Linux で `cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings` を流した結果（coordinator の試作のジョブ）。`[lib] test = false` でも、`--all-targets` は lib の試験のターゲットを組む。

| feature | 出る誤り |
|:--|:--|
| なし | 前からある6つの dead code と使わない import（`fsm.rs` の `FsmTimerOp`、`status.rs` の `result` と `from_cause_arc`、`mailbox.rs` の `try_take_cell`、`actor_cell.rs` の `strategy` の欄とメソッド、`executor_value.rs` の `with_cell`、`with_cell_mut`、`is_running`）と、lib の試験の E0599 `without_failure_catcher`（`test-support` の下の関数） |
| `test-support` | `Status::result` と `from_cause_arc` が使われない |
| `test-support`、`blocking-api` | ask の一族の約30の項目が使われない（`pattern/ask_protocol.rs` の型と関数、`wait_drivers` など）。バンドルの ask のコードだけが使う |

- どれも、kernel が単独で組まれたときの dead code である。ask の一族の分は、A2 で ask を kernel に移すと消える。feature なしの5〜6件は、分割の前からある（バンドルを `--no-default-features` や `test-support` なしで組んでも出る）。
- 決めること：分割の PR の clippy を、workspace の clippy（`cargo clippy --workspace --all-targets`。feature がそろい、`test-support` と `blocking-api` が付く）だけにするか、kernel の crate だけの clippy（feature ごと）も足すか。後者なら、上の誤りをどう扱うかも決める。

### (e) 試験用の host の待ちの時計と信号

43c698cb7 で、`KernelTestHost` に `wait_time`（`Instant`）と `new_wait_signal`（`Condvar` の信号）を足した。無いと、`blocking-api` の下の待ちの試験3つ（`a_drive_steps_until_the_wait_completes`、`a_sleep_toward_a_far_limit_lasts_at_most_a_second`、`an_attached_context_drives_the_system_until_the_wait_completes`）が落ちる。分ける前は、これらはバンドルの std の host の上で流れていた。

## 返す証跡（S10-3 の固定の版で）

| 証跡 | 方法 |
|:--|:--|
| 旧パスを使う外部のコンパイル | `crates/fraktor-testkit`（189行が `fraktor_actor::kernel::...` を使う）、`tools/no-test-support-verify`、`tools/execution-host-link-check`、`tests/ask_type_names.rs` |
| 型の同一性 | 旧パスと新パスの型を、同じ関数の引数に渡す試験（`fn same(_: fraktor_actor::adaptor::AskError) {}` に `fraktor_actor_kernel::kernel::pattern::AskError` を渡す）。17件、`TerminationWaitError`、9件 |
| std の有無 | `--no-default-features` で、`fraktor_actor::adaptor` の型が無いこと、`fraktor_actor::kernel` の型があること（`tools/no-test-support-verify`） |
| 公開面の差分 | `scripts/pub_api_diff.py` で、分ける前と後の公開名の一覧を比べる。増えるのは `fraktor_actor_kernel` の crate だけで、`fraktor_actor` の公開名は減らない |
| 許可外の再公開の拒否 | 規則の PR の対照（上の表） |
| 型名の旧と新 | 上の表の「未測」を、分けた版で実測する。`docs/migration.md` と `CHANGELOG.md` に書く |

## 利用者向けの文書の下書き

### `docs/migration.md` に足す節

> ### kernel の crate を分けた（#931 S10、#950）
>
> `fraktor_actor::kernel` は、新しい crate `fraktor-actor-kernel` の `kernel` モジュールを再公開するようになった。`fraktor_actor::kernel::...` のパスは、そのまま使える。ask の一族の9つの型と `TerminationWaitError` も、`fraktor_actor::adaptor::...` のパスで使える。
>
> 型の表示は変わる。kernel の型と ask の一族の型の名前は、`fraktor_actor::kernel::...`、`fraktor_actor::adaptor::...` でなく、`fraktor_actor_kernel::kernel::...` で始まる。`core::any::type_name`、`Message::payload_type_name()`、dead letter の行、マーカー `pekkoMessageClass`、診断のログに出る。型名を文字列で完全一致させているフィルターは、新しい名前に直す必要がある。port の型（`fraktor_actor_port::...`）と adaptor-std の型（`fraktor_actor_adaptor_std::...`）の表示は変わらない。
>
> | 型 | 旧い表示 | 新しい表示 |
> |:--|:--|:--|
> | （分けた版の実測で埋める） | | |

### `CHANGELOG.md`（新規）

> ## Unreleased
>
> ### Changed
>
> - kernel を crate `fraktor-actor-kernel` に分けた（#931）。`fraktor_actor::kernel::...`、`fraktor_actor::adaptor::...` の公開のパスは変わらない。
> - 型の表示が変わる：kernel の型と ask の一族の型の名前は `fraktor_actor_kernel::kernel::...` で始まる（`type_name`、`payload_type_name`、dead letter の行、`pekkoMessageClass`）。型名を文字列で照合している利用者は、`docs/migration.md` の表で直す。

### 測定の後の決め（運用担当、2026-12-05）

- (d) clippy：分割の PR で、kernel の crate 単独でも clippy を流す。kernel の crate は利用者が単独で依存できる crate になるので、公開する feature の組み合わせ（既定の no_std、`test-support`、`blocking-api`）で `-D warnings` が通ることを CI で守る。未使用の警告6件と `without_failure_catcher` は、#1041（PR #1064）と同じく、読む側の cfg で組む形で直す。`allow` も `cfg_attr` の `allow` も使わない。ask の一族の約30件は、A2 で ask を kernel に移すと消えるので、分割の commit で消えることを確かめる。
- (b) cargo-mutants：symlink の形（`tools/kernel-source-tests/src/kernel_src`）を採る。Windows の checkout では `core.symlinks` が要るが、kernel-source-tests を組む job（`kernel-no-std`、`quint (mbt)`、coverage の2つ、cargo-mutants）はどれも ubuntu で走り、Windows の job（`windows`）は adaptor-std の試験と、fraktor-actor と adaptor-std の clippy だけなので、`core.symlinks` の要る job は無い。
- (a) 正式な前と後の比べは、S10-3 を今の main に載せ直してから行う。

## 未決：`fraktor_actor::library_extension!` の旧パス（オーナーに上げ中、推奨は (a)）

`library_extension!` は kernel のソース（`kernel/extension/library_extension.rs:215`）で `#[macro_export]` していて、今は `fraktor_actor::library_extension!` としてバンドルの根に出ている。kernel のソースの `#[macro_export]` はこれ1つだけである。分けると `fraktor_actor_kernel::library_extension!` に移るので、旧パスを保つには、バンドルの `lib.rs` に `pub use fraktor_actor_kernel::library_extension;` の1件が要る。これは e38169 と e38154 の一覧に無い。案は、(a) この1件の承認を足す、(b) 旧パスを廃止して `docs/migration.md` に書く、(c) バンドルに転送するだけの別の macro を定義する、の3つ。答えが来るまで、分割の段取りのスクリプトはこの再公開を足さず、未決の段として残す。

### リポジトリの中の利用と、(a) のときの形

| 利用 | 種類 | (a) のときの形 | 理由 |
|:--|:--|:--|:--|
| `crates/fraktor-testkit/tests/library_extension_from_another_crate_test.rs:47` | 利用者の入口の試験 | 旧パス `fraktor_actor::library_extension!` のまま | linkme に依存しない外の crate が、バンドルのパスで登録できることを確かめる試験である |
| `crates/fraktor-actor/tests/extension_spec.rs:173`、`:176` | 利用者の入口の試験 | 旧パスのまま | バンドルの利用者として、拡張の登録の振る舞い（Pekko の ExtensionSpec）を確かめる |
| `tools/embedded-link-check/src/main.rs:43` | 利用者の入口（ボードの最終のバイナリ） | 旧パスのまま | ボードの利用者は、バンドル `fraktor-actor` に `default-features = false` で依存する（`Cargo.toml:18`）。この検査は、その利用者の最終のバイナリで、登録が `-Tfraktor-ext.x` で FLASH に置かれることを確かめる。定義元のパスに変えるには、`fraktor-actor-kernel` への依存を足すことになり、利用者の形から離れる。(b) のときは、定義元のパスと kernel の crate への依存に変える |
| `kernel/extension/library_extension.rs` の doc の例（`fraktor_actor::library_extension!(MetricsId)` と `use fraktor_actor::kernel::...`） | kernel の crate の doctest | 定義元 `fraktor_actor_kernel::library_extension!` と `fraktor_actor_kernel::kernel::...` | doctest は kernel の crate の中で組まれ、kernel の crate はバンドルに依存できない（依存の向き）。(a)(b)(c) のどれでも変える（S10-2 の手順 3） |
| `kernel/actor_system/actor_system_value.rs:129`、`:509` と `library_extension.rs` の doc のリンク（`crate::library_extension`） | intra-doc link | そのまま | `crate::` は分けた後は kernel の crate の根を指し、定義元に当たる |
| `crates/fraktor-actor/Cargo.toml:12`、`:27`、`build.rs:20`、`tools/kernel-source-tests/src/lib.rs:4` | コメント | 文の中の名前だけ | コードの参照ではない |

利用者の入口の試験3つのほかに、macro を呼ぶコードは無い。(a) のとき、中の利用を定義元に寄せる直しは、doc の例だけである。

### 今の main に載せ直した版の使い捨ての分割（probe/950-s10-3-split-v3、c658bc848、スクリプトは bbc441e4a）

ローカルの Data の空きが 150 GiB の境にあるので、ブランチの CI で確かめた。

| job、step | run | 結果 |
|:--|:--|:--|
| kernel-no-std（test-support／test-support と blocking-api） | 47403589286 | 908 passed、923 passed、どちらも 0 failed、79 ignored |
| kernel の doc の試験（host なし） | 47403593861 | 9 passed |
| kernel の clippy（feature なし、test-support） | 同上 | どちらも `-D warnings` で通った（#1064 の直しと、be12d77af の試験の側の直しの後） |
| kernel の clippy（test-support と blocking-api） | 同上 | 33件の未使用（ask の一族、待ちの口の `wait_drivers`、`reading`、`upgrade`、`AskDeadline::from_timeout` など、`Status::result`）。どれもバンドルの ask だけが使う。A2 で ask を kernel に移すと消える見込み |
| kernel の thumbv7em の check（blocking-api） | 同上 | 通る（同じ33件の警告） |
| バンドルの check（`--no-default-features`） | 同上 | 通る |
| バンドルの check（既定） | 同上 | ask の一族の15件の誤り（E0116 4、E0599 4、E0603 4、E0624 3）だけ。A2 待ち |
| syn-check（kernel の crate、バンドル） | 同上 | 違反 0（231、492 ファイル） |
| cargo-mutants（symlink） | 47403605551 | 36件、捕まえた34、組めない2（分けない版と同じ） |
| quint (mbt) | 47403599361 | バンドルの行（ask で組めない）で落ちる。kernel の MBT は前の版で 73 passed |

## S10-3 の本物のブランチ（`j5ik2o/issue-950-s10-3-split`、元は 62db6d662）

A2 はオーナーが承認した（オーナー承認、公開の仕様）。承認の契約：port 0.1.0 と、版を名前に持つリンクの記号。host と期限の時計は1つの提供元が `define_execution_host!(Host, deadlines)` で登録し、1つのバイナリの host はちょうど1つ。公開名は `fraktor_actor_port` の `DeadlineTimer`、`deadline_timer`、`DeadlineDecision`、`DeadlineJob`。`blocking-api` を有効にした `ActorSystem` は、ask を呼ばなくても期限の時計を必要とする。期限の時計は std の adaptor が持つ。`blocking-api` を有効にしなければ、新しい port でも1つの引数の登録が使える。

### コミット

差し替えられるように、段ごとにコミットを分けた。

| 段 | SHA | 中身 |
|:--|:--|:--|
| (1) | 812fd683a | `python3 scripts/s10_3_split_kernel.py --apply` の結果だけ。これだけではバンドルの既定の組み立ては通らない（ask の一族の誤り）。スクリプトは f68947223 で、main の #1093（MBT の再生の選択）に合わせ、`mbt-replays.json` の kernel の行を kernel-source-tests の試験に向ける。#1104 の再生の試験は、62db6d662 で test-support の口を外した（kernel の crate だけの clippy の feature なしで組むため） |
| (1) の続き | 496cb648e | 分割のスクリプトの SYN-CHECK-FIXTURES の段。移る間の許しを外したので、kernel のファイルを試す fixture 11組を kernel の crate に移し、`kernel_allowed` と `today_allowed` は「分ける前の形が落ちる」試験にした。`notes/module-wiring.md` を直した（#1102 の `KERNEL_CRATE` の12件を保つ） |
| (1) の続き | 89c7ef999 | #1104 の再生 `system-replay-tail` を、kernel-no-std の job の「kernel unit tests with the blocking waits (#950)」で確かめる。その step を `scripts/mbt_test_selection.py` で包み、job に「MBT replays are selected」を足し、一覧を集める job に `kernel-no-std` を足した |
| (1) の続き | 1af18496b | embedded-link-check が、リンカの台本を書く kernel の crate の build script の `OUT_DIR` を読むようにした。分割の後もバンドルの `OUT_DIR` を読んでいたので、置き場所は正しいのに4行とも unexpected だった（macOS で実測）。(2)、(3) に依らない |
| (1) の続き | 3e866a603 | 台帳の検査（決定 A）。主ファイルの外のケースを、そのファイルを含む crate で確かめ、`FrequencySketchSpec` の2件を kernel の crate に向けた |
| (1) の続き | fd804cd77 | verify_green は、主ファイルの外の各ケースを、そのファイルを含む crate の試験の流し方で流す（coordinator の決定） |
| (2) | 90ad3f82a | port：`deadline.rs`、`define_execution_host!(Host, deadlines)`、印と値の組を返す `…_v0_1_0` の記号、版 0.1.0。port を名指す Cargo.lock を直した |
| (2) | d5e1f242d | ask の固有メソッド6つと型9つを kernel の crate（`pattern` に7つ、`actor` に2つ）に移し、バンドルの `src/adaptor.rs` は承認の9件だけを再公開する。ask の protocol は `AskTimer::LINKED`（port の `deadline_timer()`）を使い、`ActorSystem::start` は `blocking-api` のとき期限の時計を1回読む。C' の時計は adaptor-std の `StdExecutionHost` の `DeadlineTimer` に移した。kernel-test-host は port だけで組んだ std の期限の時計を持ち、`(KernelTestHost, deadlines)` を定める。ask の MBT を kernel に移し、ci.yml の quint-connect MBT のバンドルの行を消した。バンドルの `spin` を外した。kernel の crate だけの clippy（3つの feature の組み）を CI の check に足した。型名の試験、試験の対応表、ライセンスの線引きの一覧 |
| (2) | 0051e4cd2 | execution-host-link-check：A2 の試作の `deadline/` と、check.py を分けた形を、案 a だけにして取り込んだ。本物の kernel の crate の対照 `real-kernel/` を足した |
| (2) | c97a7ff0e | `docs/migration.md`、`CHANGELOG.md`（新規）、固定案の文書に補足6・7 |
| (2) | 0bffab090 | この節（計画の文書） |
| (2) の直し | 0b442d0d9 | 固定案の文書の §14 を main の文（印は `static PROVIDER` の番地）に戻した（試作のブランチの文は、文字列の印の古い文だった）。`tests/kernel_util_compatibility.rs` の doc の文を、新しい表示に合わせた。この節に規則の変更と残る判断を足した |
| (2) の続き | 427bfa8c6 | `define_execution_host!` を公開の API として説明し、2つの形の doctest と移行注記を足した（決定 2） |
| スクリプトの削除 | 4fe94e057 | 分割のスクリプトとその試験を消した（決定 C） |
| (3) | 5bb7479a8 | バンドルの `src/lib.rs` の `pub use fraktor_actor_kernel::library_extension;` とその doc |

この表の SHA は、main 9e53237c0 に載せ直した版のものである。下の「流したもの」と型名の実測の SHA（edd73b493、42f681615 など）は、載せ直す前の版（base b9b748ee0）で流した記録で、そのまま残す。

(2) の4つで 78 ファイル（追加 31、変更 33、移動 13、削除 1）。crates の内訳は kernel 17、port 5、バンドル 6、adaptor-std 3、adaptor-tokio の lock 1。tools は execution-host-link-check 33、ほかの tools の lock と kernel-test-host 6。

### 型名の表示（実測）

旧と新の表は `docs/migration.md` の「型の表示」にある。新しい表示は edd73b493 の `tests/ask_type_names.rs`（9つの型の完全一致、旧いパスと定義元の同一性、`payload_type_name`、dead letter の行）、`tests/kernel_type_names.rs`（`TerminationWaitError`、`Identify`、`Timeout`、`ByteString` の完全一致と同一性、dead letter の行）、`tests/kernel_util_compatibility.rs` で実測した。旧い表示は、ask の9つが fb14591bf（固定案 §9）、`TerminationWaitError`、`Identify`、`Timeout` が 42f681615 の `tests/kernel_type_names.rs`（このブランチの元で流した、下の表）、`ByteString` が 2f49791f4 である。系のメッセージの種類（`…::system_message::Create`）は、分けた版では未測。

### 流したもの（macOS、`-j 4`、2026-12-05）

前の段のビルドが温まっていたので、時間はほとんど 0〜2 秒である。終了値 101 の1行は、下の「(2) の時点で組めないもの」。

| SHA | 開始 | 時間 | 終了値 | コマンド | 結果 |
|:--|:--|:--|:--|:--|:--|
| edd73b493 | 06:58:54 | 0s | 0 | `cargo check -p fraktor-actor`（既定、`--no-default-features`、`--no-default-features --target thumbv7em-none-eabihf`） | 3つとも通った |
| edd73b493 | 06:58:54 | 0〜1s | 0 | `cargo check -p fraktor-actor-kernel --target thumbv7em-none-eabihf`（feature なし、`--features blocking-api`）、`cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf` | 通った |
| edd73b493 | 06:58:55 | 0s | 0 | `cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings`（feature なし、`test-support`、`test-support,blocking-api`） | 3つとも通った。前の版の33件の未使用は、ask を kernel に移して消えた |
| edd73b493 | 06:58:55 | 0s | 0 | `cargo clippy -p fraktor-actor-port -p fraktor-actor-adaptor-std --all-targets -- -D warnings` | 通った |
| edd73b493 | 06:58:55 | 2s | 101 | `cargo clippy -p fraktor-actor-port -p fraktor-actor-adaptor-std -p fraktor-actor --all-targets -- -D warnings` | バンドルの `tests/extension_spec.rs` の `fraktor_actor::library_extension!` だけが E0433 で落ちる（(3) を待つ） |
| edd73b493 | 06:58:57 | 0〜1s | 0 | `cargo test -p fraktor-actor-port --lib`、`-p fraktor-actor-adaptor-std --lib` | 56 passed、90 passed（adaptor-std の `deadline` の3本を含む） |
| edd73b493 | 06:58:58 | 1s | 0 | `cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support` | 908 passed、84 ignored |
| edd73b493 | 06:58:59 | 1s | 0 | 同上 `--features test-support,blocking-api` | 942 passed、86 ignored。移した ask の試験 21本（`ask_future` 17、`status_reply` 4）を含む。ignored はどれも MBT |
| edd73b493 | 06:59:00〜06:59:05 | 0〜2s | 0 | `cargo test -p fraktor-actor --test` の `actor_selection_ask_spec`、`actor_status_ask_spec`、`cross_system_death_watch_test`、`identify_auto_receive_test`、`actor_system_spec`、`ask_type_names`、`kernel_type_names`、`kernel_util_compatibility`、`status_reply_spec`、`status_reply_test`、`actor_timeout_spec` | 12、11、10、11、15、4、4、13、20、6、2 passed |
| edd73b493 | 06:59:05 | 1s | 0 | `cargo fmt --check` | 通った |
| edd73b493 | 06:59:06 | 0〜1s | 0 | syn-check（`crates/fraktor-actor-kernel`、`fraktor-actor`、`fraktor-actor-port`、`fraktor-actor-adaptor-std`）と、その試験 | 違反 0（504、219、33、28 ファイル）。試験は通った |
| edd73b493 | 06:58:31 | 9s | 0 | `python3 tools/execution-host-link-check/check.py` | 82 行（41 の構成 × debug と release）、ok 68、記録だけ 14、unexpected 0 |
| edd73b493 | 06:59:08 | 0s | 0 | `python3 tools/execution-host-link-check/check_test.py` | 29 passed |
| 42f681615 | 06:59:35 | 12s | 0 | `cargo test -p fraktor-actor --test kernel_type_names`、`--test kernel_util_compatibility`、`--test ask_type_names`（分ける前の版。旧い表示の実測） | 3、13、3 passed |

- 期限の通知：S8 の試験（誰も系を回さなくても期限の時刻に watcher に通知が出る、時計の無い boundary、止まった watcher が別の期限を遅らせない、返信と期限の競合、取り消し）は、kernel-source-tests で kernel-test-host の時計の上で通った。製品の時計（adaptor-std の `StdExecutionHost`）での期限の通知は、バンドルの `cross_system_death_watch_test` の `r8_watch_ask_temporary_replier_on_reply_after_reply_and_on_timeout` の (c)（ask の期限が、誰も future を見る前に watcher に通知する）で通った。時計の単体の振る舞いは adaptor-std の `deadline` の3本。
- 自前の host：本物の kernel の crate の対照（下）、kernel-test-host（`(KernelTestHost, deadlines)`）、バンドルの no_std の noop（1つの引数の登録、`blocking-api` なし）。
- python：`check_crate_dependencies.py` とその試験、`check_kernel_source_tests_manifest.py` とその試験、ライセンスの検査（1944 ファイル、誤り 0）、`check_src_hygiene.py`（違反 0）、`compare_test_runs_test.py` は通った。下の2つは落ちる。

### 本物の kernel の crate の対照 (iii)（`tools/execution-host-link-check/real-kernel/`）

本物の `crates/fraktor-actor-kernel` を `blocking-api` で組み、バイナリが自分で host を定めて系を1つ開始し、ask を呼ばない。

| 行 | macOS debug | macOS release | Linux、Windows |
|:--|:--|:--|:--|
| `define_execution_host!(Host)` だけ | `___fraktor_actor_port_deadline_timer_v0_1_0` の名前つきの欠落（host の記号は誤りに出ない） | 同じ | CI 待ち（ubuntu と macOS の `execution-host-link-check`、MSVC はブランチだけのジョブ） |
| `define_execution_host!(Host, deadlines)` | リンクし、系が開始した（`nm` で host と期限の記号の定義が1つずつ） | 同じ | CI 待ち |

fixture の kernel で測った §24 の選んだ仕組み（系の開始で `deadline_timer()` を1回呼ぶ）が、本物の kernel の crate でも同じ結果になった。`nm` では、本物の kernel の rlib が期限の記号を参照する。

### (2) の時点で組めないもの、落ちるもの

- `fraktor_actor::library_extension!` を使う3か所（`crates/fraktor-actor/tests/extension_spec.rs`、`crates/fraktor-testkit/tests/library_extension_from_another_crate_test.rs`、`tools/embedded-link-check/src/main.rs`）は、(3) のコミットまで組めない。`--all-targets` の clippy とワークスペースの試験は (3) の後で通る見込み。
- `ledger/tools/pekko_baseline.py check-ledger`：(1) で `FrequencySketchSpec` の `rust.cases_outside_test_file` の2件（`frequency_sketch_value_test.rs`、`fast_frequency_sketch_test.rs`）が kernel の crate に移り、外の試験が `rust.crate` の `src` の下にあることを求めていた台帳の検査は落ちていた。決定 A で、(1) の続きのコミットで直した（下の「残る判断と未測」）。
- `scripts/s10_3_split_kernel_test.py`：試験は今の木にスクリプトを流すので、(2) の後は ci.yml とバンドルの manifest が「旧とも新とも違う」で3本落ちていた。スクリプトとその試験は、分割の PR の前に消した（下の「残る判断と未測」）。
- CI 待ち：ワークスペースの全試験、MBT（kernel-source-tests の ask の MBT を含む）、kernel の crate の doc の試験（ワークスペースの feature の統合の下）、Linux と Windows のリンクの対照、試験の前と後の比べ（`compare_test_runs.py runs`）。

### `fraktor_actor::library_extension!` の旧パス（(3)、承認済み）

(3) はバンドルの `src/lib.rs` の `pub use fraktor_actor_kernel::library_extension;` とその doc だけのコミットである。今の main の規則（`KERNEL_CRATE`）はこの名前を許さないので、(3) を入れた木の syn-check は1件の違反になる（`crates/fraktor-actor/src/lib.rs:19:1: module-wiring`）。CI は base の syn-check を流すので、規則の変更は先の PR で入れる必要がある。このブランチでは規則を変えていない。規則の変更は #1102（オーナーの承認）で main 9e53237c0 に入ったので、この版の (3) のバンドルの違反は 0 になる。

先に入れる規則の PR の中身（行番号は main b9b748ee0）：

| ファイル | 変更 |
|:--|:--|
| `tools/syn-check/src/rules/module_wiring/port_reexport.rs:142`〜`:143` | `KERNEL_CRATE` の `allowed` の `("src/lib.rs", &[], "kernel"),`（:142）の次に `("src/lib.rs", &[], "library_extension"),` を足す。:126〜:132 の doc に の答えで承認したことを足す |
| `tools/syn-check/notes/module-wiring.md:65`、`:68`、`:70` | `KERNEL_CRATE` の件数 11 を 12 にし、`src/lib.rs` の行に `pub use fraktor_actor_kernel::library_extension;`（`fraktor_actor::library_extension!` の旧パスを保つ）を足す |
| `tools/syn-check/tests/ui/synthetic/module-wiring/port_reexport/split_allowed/crates/fraktor-actor/src/lib.rs` | 通る行として `pub use fraktor_actor_kernel::library_extension;` を足す（試験 `the_layout_after_the_kernel_split_passes`、main の `tests/module_wiring.rs:384`） |
| `.../port_reexport/bundle_kernel_rejected/`（試験 `reexports_from_the_kernel_crate_outside_the_approved_ones_fail`、:426） | 落ちる対照を足す：kernel の crate の根のもう1つの macro `pub use fraktor_actor_kernel::_linkme_macro_LIBRARY_EXTENSIONS;`、別名 `pub use fraktor_actor_kernel::library_extension as register;`、ワイルドカード `pub use fraktor_actor_kernel::*;`、別のファイル（`src/adaptor.rs`）からの同じ行、モジュールを通る道 `pub use fraktor_actor_kernel::kernel::library_extension;`、インラインのモジュールの中と関数本体の中。kernel の crate 自身と3つ目の crate（`third_crate`）が同じ行を書くと落ちることも足す |

実測（macOS、2026-12-05、コミットしない書き換え）：(3) を入れた木で、`port_reexport.rs` に上の1行を足して syn-check を組み直すと、バンドルの違反は 1 から 0 になり、kernel の crate も 0 のまま、`cargo test --manifest-path tools/syn-check/Cargo.toml --test module_wiring` は 33 passed だった。書き換えは戻した。

### 残る判断と未測

- 台帳の検査（上の「(2) の時点で組めないもの」）は、決定 A（coordinator）で直した。`ledger/tools/ledger_outside_check.py` は、主ファイルの外の各ケースを、そのファイル自身を含む crate で確かめる（その crate の `src` の下の `*_test.rs` で、その crate の入口からちょうど1つのモジュールのパスで届く）。台帳の `FrequencySketchSpec` の2件は kernel の crate のパスに直した。コミットは (1) の続きに置いた。`verify_green` の外のケースの証拠（`ledger_case_targets.full_names_for_outside`、`outside_evidence.check`）も、coordinator の決定 で、各ケースのファイルを含む crate の試験の流し方で流すようにした。流し方は `ledger/tools/ledger_test_runs.py` の表 `TEST_RUNS` にあり、kernel の crate のケースは `tools/kernel-source-tests` を `--no-default-features --features test-support,blocking-api` で流し、名前は `kernel_crate::` で始まる。
- `define_execution_host!` は、決定 2 で公開の API にした。`#[doc(hidden)]` と「API ではない」の文を外し、2つの形と、1つのバイナリの host はちょうど1つであることを doc と `docs/migration.md` に書いた。2つの形の例は、それぞれ別のバイナリの doctest として、リンクして動く。
- `scripts/s10_3_split_kernel.py` とその試験は、分割の PR の前に消した。(1) はこのスクリプトが 62db6d662 で作った（上の「試験と計測の前と後」）。CI と fast gates はどちらも参照していなかった。`scripts/compare_test_runs.py` と、#950 で足した `place` と `list` は残す。
- 未測：aislop（A2 の試作のブランチで `check` の job を止めたもの）、`scripts/pub_api_diff.py` による公開名の前と後の比べ、MBT、Linux と MSVC のリンクの対照、ワークスペースの全試験。

