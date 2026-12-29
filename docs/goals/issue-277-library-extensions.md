# ゴール G0issue277：ExtensionSpec のケース5・6（library-extensions の自動の読み込み）

**状態：実装済み（2026-12-03）。** 2026-12-03 にいったん中断し（RED の 6cd2e0f3 まで）、同じ日に再開した。§6 の4つの問いには Home が答えた。設計の独立レビューは、オーナーの指示で行わない（問4）。設計と差分の照合は実装した者が行い、§8 に記録した。

## 目的

[Issue #277](https://github.com/fraktor-io/fraktor-rs/issues/277) は、Pekko v2.0.0 の `actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala` のうち、#193 から分けた2件を移す。

- ケース5「allow for auto-loading of library-extensions from reference.conf」：ライブラリが申し出た拡張が、利用者が何も渡さないシステムでも作られる。
- ケース6「not create duplicate instances when auto-loading of library-extensions」：同じ拡張が何度申し出されても、作られるのは1回だけである。

台帳では、ケース6は #193 で、`ExtensionStartup::library_extension` に同じ識別子を3回並べる形で移植済み（`ported: 5` の1件）だった。この issue では、ケース6を自動の登録を含む形に直し、ケース5を足した。結果は `ported: 6`、`passing: 6`、作らない区分2件（承認済み）であり、ノードは green になった。

## 対象ノード

| id | Rust の統合テスト | 原典のケース数 |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala` | `crates/actor/bundle/tests/extension_spec.rs` | 8 |

6件を移植した。作らない区分の2件は、オーナーが 2026-11-26 に承認した（オーナー承認の問い1）。ノードの `goal` は、#193 のときの `G0issue193` から、このゴールに移した。

## 1. 登録と収集の仕組み

原典の `reference.conf` は、ライブラリの jar が自分の設定ファイルで `pekko.library-extensions += "..."` を申し出る仕組みである。Rust には相当するものが無いため、リンク時に集める [linkme](https://docs.rs/linkme) の分散スライスで写した。

- fraktor-actor が分散スライス `LIBRARY_EXTENSIONS: [LibraryExtension]` を1つ持つ（`#[doc(hidden)]`）。要素 `LibraryExtension` は、印（`u32`）と、登録の関数 `fn(&mut ActorSystem) -> Result<(), ExtensionError>` を持つ。
- ライブラリの crate は `fraktor_actor::library_extension!(識別子の式);` と書く。マクロは `const _: () = { ... };` の中に、`#[linkme(crate = $crate::linkme)]` を付けた静的な要素を1つ置く。第三者の crate は linkme に直接依存しない。そのために fraktor-actor の根で linkme を `#[doc(hidden)]` で再公開する（§7 の抑制の1行）。
- システムの開始時の順序は、自動で集めた列、`ExtensionStartup` のライブラリの列、通常の列の順である。#193 で API の契約にした「ライブラリの列が先」を、自動の列を含めて保つ。自動の列の中の順序はリンクの順序で決まり、保証しない（原典の `library-extensions` の並びも、設定の合成の順に依る）。
- 第三者の crate の登録は、その crate が最終のバイナリにリンクされたときだけ入る。どの記号も使われない crate は丸ごと落ちるため、利用者は `use その_crate as _;` を書く。これを `library_extension!` の rustdoc に書いた。

## 2. no_std と組み込みでの扱い

linkme は `no_std` で動き、kernel の制約（`std` を使わない）に合う。

cortex-m-rt の既定の link.x では、linkme の節が RAM の LOAD 区画に置かれ、起動時の `.data` の写しに入らない（issue #277 の本文の運用担当の実験）。件数は正しく見えるのに、中身は電源投入時の RAM の値になる。対応は次の3点である。

1. fraktor-actor の `build.rs` が、`OUT_DIR` にリンカの断片 `fraktor-ext.x` を書き、`cargo:rustc-link-search` で出す。断片は節 `linkme_LIBRARY_EXTENSIONS` と `linkm2_LIBRARY_EXTENSIONS` を `> FLASH` に置き、`INSERT AFTER .rodata;` で既定の link.x に差し込む。節の名前は、`build.rs` がスライスを宣言するソース（`src/kernel/extension/library_extension.rs`）の `pub static <名前>: [LibraryExtension];` の行から読んで組み立てる。行が見つからなければビルドが失敗するので、名前の食い違いは黙った故障にならない。
2. 利用者は最終のバイナリの側で `-Tfraktor-ext.x` を1行足す。ライブラリの build.rs からは最終のバイナリのリンク引数を足せないため、この1行はゼロにできない（cortex-m-rt の `-Tlink.x`、defmt の `-Tdefmt.x` と同じ）。
3. 1行を忘れたことを起動時に検出する。印は2種類あり、fraktor 自身の登録（`FRAKTOR_MARK`）とマクロの登録（`LIBRARY_MARK`）を区別する。fraktor-actor は印の入った登録（番兵）を1件入れる。系は、どの登録の関数も呼ぶ前に、次の3つを確かめる。
   - すべての要素の印が2種類のどちらかである。印は `read_volatile` で読み、静的な初期値からの定数畳み込みで検査が消えないようにする。
   - 番兵が集めた列の中にある。検査が番兵の静的な値を直接参照するので、リンカは番兵を落とせない。
   - fraktor 由来の印の数が、期待の数（いまは番兵の1件）と一致する（問2）。fraktor 自身の拡張の crate を足したら、期待の数をその分だけ増やす。

検査は、要素の列と番兵と期待の数を受け取る関数（`LibraryExtension::verify`）で、実機でしか起きない故障を、印を壊した要素の列でホストの単体テストから確かめる（§8）。

ESP32 と RISC-V の link.x は確かめていない。

## 3. 重複したときに1回だけ作る不変条件

不変条件は既存の登録表がすでに持っている。`register_extension` は `TypeId::of::<E>()` を鍵にし、`Created` はその値を、`Failed` は保存した失敗を返し、生成をやり直さない（#193 の設計 §2 の2・3・6）。自動の列、ライブラリの列、通常の列は、どれも同じ `register_extension` を通るため、同じ識別子の型が何度申し出されても生成は1回である。この issue で新しい仕組みは足していない。

テストの数え方は変えた。リンク時の登録は静的な値しか持てず、識別子の値に `Arc` の数え手を持たせられない。そのため、生成の回数をシステムの名前ごとに数える静的な表を置き、ケース5・6は他のテストが使わない名前でシステムを作る。

## 4. 公開 API への影響

- 足したもの：`library_extension!` マクロ（crate の根）、`kernel::extension::LibraryExtension` 型（マクロが使う。構築子 `registered_by_library` は `#[doc(hidden)]`）、`kernel::extension::LIBRARY_EXTENSIONS`（`#[doc(hidden)]`）、`fraktor_actor::linkme`（`#[doc(hidden)]`）。
- 変えたもの（問1、案A）：すべての構築子が自動の列を読み込む。自動の拡張の生成の失敗と、番兵の検査の失敗は、`with_extensions` では `Err`、ほかの構築子（`new`、`with_setup`、`with_failure_catcher`、`with_setup_and_failure_catcher`、`with_dead_letter_trampoline`、`without_failure_catcher`）では、半ば開始した系を終えてから panic になる。構築子の中身は非公開の `start`（拡張を作らない開始）に移し、各構築子は設定（catcher、trampoline）を入れてから自動の列を読み込む。
- `scripts/pub_api_diff.py` の差分は PR 本文に載せる。

## 5. テスト

`crates/actor/bundle/tests/extension_spec.rs`：

| 原典のケース | テスト | 形 |
|:---|:---|:---|
| 5 allow for auto-loading of library-extensions from reference.conf | `allows_auto_loading_of_library_extensions` | `ActorSystem::new` だけで作ったシステムで、生成が1回、`has_extension` が真 |
| 6 not create duplicate instances when auto-loading of library-extensions | `does_not_create_duplicate_instances_when_auto_loading_library_extensions` | リンク時の登録2件、ライブラリの列1件、通常の列1件で、生成が1回 |

原典の設定の読み戻し（`listedExtensions.count(...)` が1／3）は、#193 と同じ理由で移さない。

`crates/actor/bundle/src/kernel/extension/library_extension_test.rs`（台帳の外の単体テスト）：このバイナリの登録が検査を通ること、印の無い要素は登録の関数を呼ぶ前に拒まれること、番兵が列の外にあると拒まれること、fraktor 由来の数が期待と違うと拒まれること、検査を通った列はすべて実行されること。

## 6. 問いと答え

1. どの構築子で自動の列を読み込むか。答え：案A（すべての構築子。失敗は `with_extensions` で `Err`、`new` と `with_setup` で panic）。
2. 期待の数と登録数の突き合わせ。答え：推奨の案（fraktor 由来の登録だけを非公開で区別し、期待の数と突き合わせる。PR は Closes #277）。
3. 登録の書き方。答え：`fraktor_actor::library_extension!` のマクロ案。
4. 設計の独立レビュー。答え：オーナーの指示で行わない。設計と差分は実装した者が照らし合わせる。

## 7. 抑制の1行と別の crate からの展開

linkme の再公開 `pub use linkme;`（`crates/actor/bundle/src/lib.rs`）は、syn-check の module-wiring が外部クレートの再エクスポートとして違反にする。マクロの展開から linkme を参照する経路はほかに無いため、抑制コメントを1行置いた。オーナーが「1行だけ許可」と承認した（オーナー承認。抑制が効くのはこの1文だけであることを syn-check で確かめた。直後に外部クレートの再エクスポートをもう1文置くとその文は違反になり、コメントを外すと元の文が違反になる。

linkme に依存しない別の crate（fraktor-testkit）から実際にマクロを展開する試験 `crates/actor-testkit/bundle/tests/library_extension_from_another_crate_test.rs` を置いた。展開は fraktor-actor が再公開した linkme を通るときだけコンパイルでき、登録が何も渡さない系に届くことを確かめる。ローカルの Rust ビルドを止めていた間に書いたため、この試験の実行は GitHub の CI で確かめる。

## 8. 設計と差分の照合、確かめたこと

- 設計の §1〜§4 と差分は一致する。設計の案からの変更は2点である。(a) fraktor 由来かどうかを別の欄でなく印の値で区別した（印が壊れていれば区別も読めないので、欄を分けても得るものが無い）。(b) 検査の関数は自由関数でなく `LibraryExtension` の関連関数にした（リッチドメインモデルの規約）。
- 負の対照：検査の3つの分岐を1つずつ外すと、それぞれ対応する単体テストが落ちることを確かめた（印、番兵の位置、fraktor 由来の数）。揮発の読みを普通の読みに変えた変異はホストでは観測できない（予想どおり）。
- thumbv7em：`cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` が通る。
- 断片でのリンク：作業用の cortex-m-rt 0.7 のバイナリ（release、LTO）で、拡張を1件登録する crate をリンクして確かめた。`-Tfraktor-ext.x` が無いと `linkme_LIBRARY_EXTENSIONS` は RAM（VMA＝LMA＝0x2000000c）に置かれ、`.data` の写しの外になる。有ると FLASH（0x080569ac、`.rodata` の直後）に置かれ、大きさは2件分（番兵と登録1件）である。逆アセンブルで、印の読み込みが FLASH の範囲を走査し、2つの印と比べる命令が残ることを確かめた。エミュレータが無いため、実行しての確認はしていない。
