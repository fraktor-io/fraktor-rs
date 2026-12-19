# cfg-std-forbid（旧 cfg-std-forbid-lint、`cfg_std_forbid`）

## 旧 lint から写したもの

- 旧 lint は内部で syn を使ってファイルを読み直していた。判定は旧 `lib.rs` の `collect_forbidden_spans` 以下をそのまま写した
- 禁止するのは 2 つ
  - `cfg` 属性のうち、条件に `feature = "std"` を含むもの（`any(...)` や `all(...)` の中も見る。`not(...)` の中は見ない）。
    ファイル、アイテム、フィールド、文、式など、syn が訪問するすべての属性が対象（旧 `visit_attribute`）
  - `use` のツリーのどこかに `std` というセグメントがあるもの（`use std;`、`use ::std::...`、`use std as s;`、
    `use crate::a::std::B;` も違反）。関数本体の中の `use` も対象
- 例外は cfg(test)。`#[cfg(test)]` か、`test` を含み `not` と `any` を含まない `all(...)` が付いたアイテムの中は、
  ファイルの残りの部分と切り離して丸ごと許す。ファイルの `#![cfg(test)]` はファイル全体を許す
  （旧 `attr_is_cfg_test`、`meta_requires_test`、`meta_allows_without_test`）。
  `cfg(any(test, feature = "std"))` は例外にならず、`cfg(all(test, not(...)))` も例外にならない
- 報告位置は、属性はその `#` の位置、`use` はアイテムの先頭（属性を含む）（旧 `attr.span()`、`item_use.span()`）

### 適用範囲

- 旧 lint は既定レベルが `Allow` で、パスの判定を持たなかった。適用範囲は lint レベルで決まり、
  旧 fraktor-rs では core クレートのルートの `#![deny(cfg_std_forbid)]` で有効にしていた。
  旧 UI テストも、各ケースの先頭の `#![deny]` で有効にしている
- `Layout::Legacy`：1 ファイルからは決まらないので、次のどちらかが成り立つファイルを適用範囲とする近似にした
  - そのファイル自身の内側属性に `#![deny(cfg_std_forbid)]`、`#![warn(...)]`、`#![forbid(...)]` がある
  - そのファイルを含む最も近い `src` ディレクトリの `lib.rs` か `main.rs` の内側属性に、同じものがある
- `Layout::Ng`（暫定形）：適用範囲は kernel のソース（`crates/<crate>/src/kernel.rs` と `crates/<crate>/src/kernel/**`）。lint レベルは読まない

## 写せなかったもの、変えたもの

- **ファイルをまたぐ cfg(test) の例外を足した。** 親モジュール（またはその祖先）が `#[cfg(test)] mod <name>;` で宣言しているファイルは、
  丸ごと許す。旧 lint は rustc がコンパイルしたファイルだけを見ていたので、テストをビルドしない実行ではこれらのファイルを見ていなかった。
  またインラインの `#[cfg(test)] mod tests { ... }` は旧 lint でも許されていた。この例外が無いと、
  `<module>/tests.rs` に置くテスト（tests-location の規約）がすべて違反になる。親は `<dir>.rs`、`<dir>/mod.rs`、
  `src` 直下なら `lib.rs` か `main.rs` を探す。この段ではファイル直下の `mod` 宣言だけを見る（インラインの mod の中は下記）
- 同じ例外を、sibling test hook にも適用した。`<module>_test.rs` は、隣の `<module>.rs` にある
  `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;` で宣言されていれば丸ごと許す。tests-location が求める形が
  これなので、テストファイルはふつう自分の名前では宣言されない。`cfg(test)` の無い `#[path]` 宣言は例外にしない
- `#[path]` で読む `<module>_test.rs` が宣言した子のモジュール（`mod <name>;`）も、同じ例外の鎖でたどる（#995）。
  `#[path]` で読むファイルは、mod.rs と同じに、宣言した子を自分のディレクトリから読む。単体試験のファイルが MBT
  （`<name>_mbt_test.rs`）や補助のモジュールをこの形で宣言する。親の `<dir>.rs` に宣言が無いときだけ、同じディレクトリの
  `*_test.rs` のうち sibling test hook で読まれるものを探す。名前が `_test.rs` で終わるだけのファイルは例外にしない
- インラインの mod の中の `mod <name>;`（`mod stage4a { mod x; }`）も、同じ例外の鎖でたどる（#1780）。上の 2 つで宣言が
  見つからないときだけ、祖先のディレクトリのモジュールファイル（`<dir>.rs`、`<dir>/mod.rs`、`src` 直下の `lib.rs` か `main.rs`、
  sibling test hook で読まれる `*_test.rs`）から前向きにたどり、ネストしたインラインの mod と `#[path]` を rustc と同じに解決する
  （`#[path]` は、ファイル直下ではそのファイルのディレクトリから、インラインの mod の中ではその mod のディレクトリから読む）。
  `cfg(test)` は `mod <name>;` の側、囲むインラインの mod の側、インラインの mod の `#![cfg(test)]` のどれに付いても例外になる
- 鎖の途中で宣言するファイル自身に `#![cfg(test)]` があるときも、そこから先を丸ごと許す（#1780）
- この前向きの解決は、ファイル直下の `#[path]` 付きの `mod x;` も読む。sibling test hook で読む `*_test.rs` の
  `#[cfg(test)]` の鎖の下にある `#[path = "dir/x.rs"] mod x;` の `x.rs` も例外になる（#1780 より前は、名前で照合する段が
  `#[path]` 付きの宣言を飛ばしていたので違反になっていた）
- `#[path]` の値は正規化しない。`../` を含む `#[path]` で読むファイルは宣言が見つからず、違反のまま残る（安全な側に倒れる）
- 旧 lint が `#[allow(cfg_std_forbid)]` を見たとき、その属性以降を囲むアイテムの終わりまで許していた挙動は写さない（下記）
- lint レベルの近似で拾えないもの：`Cargo.toml` の `[lints]`、`RUSTFLAGS` や dylint の設定、`#![cfg_attr(..., deny(cfg_std_forbid))]`、
  親モジュールの `#[deny(cfg_std_forbid)] mod x;`、アイテムの外側属性の `#[deny]`。どれも 1 ファイルの構文からは決まらない
- 違反メッセージは旧 lint の主メッセージに、移し先を 1 文で続けた。旧 `help` にあった `#![allow(cfg_std_forbid)]` の案内は、抑制の手段が無いので書かない

## 例外規定と抑制

- 旧 `#[allow(cfg_std_forbid)]` と `#![allow(cfg_std_forbid)]` は写さない。抑制の手段は無い（#1044）。`syn-check:` のコメントは、それ自体が違反になり、何も抑制しない。ルールは `#[allow]` 属性も読まない
- 旧 UI の `core_allow.rs` は、旧 lint が許可していた 4 行目も違反になる。意図した差異として `SPEC.differences` に書いた
- 旧 UI の `non_core_ok.rs` はファイルの `#![allow]` だけを持ち、`#![deny]` を持たない。Legacy の適用範囲に入らないので、フィクスチャは変えずにクリーンになる

## 既知の限界

- **別名の再エクスポートを経由した std の利用は検出できない。** 別のモジュールが `pub use std::sync::Arc as Shared;` していて、
  それを `use crate::util::Shared;` で import する場合、import する側には `std` が現れない。syn は名前解決をしないためである
  （再エクスポートする側が適用範囲にあれば、そちらは違反になる）
- **`use` 以外の位置の `std::` パスは見ない。** 旧 lint も `Item::Use` だけを見ていた。式や型の中のフルパス
  （`std::time::Instant::now()`、`let _: std::sync::Arc<u8>`）、`extern crate std;`、マクロの中の `std::` は検出しない
- cfg の条件式は評価しない。`feature = "std"` を含むかどうかを構文で見るだけである
- `#[cfg(test)]` が付いた impl のメソッドやトレイトのメソッドは syn のアイテムではないので、例外にならない。
  その本体の `use std::...` は違反になる（旧 lint と同じ）
- インラインモジュールの中の `#[cfg(test)] mod x;` が宣言するファイル（`mod a { #[cfg(test)] mod tests; }` の先）と、上の sibling test hook 以外の `#[path]` で指すファイルは、ファイルをまたぐ例外の対象にならない

## 適用範囲の確定事項

- **ng での適用範囲。** kernel のソース全体（`crates/<crate>/src/kernel.rs` と `kernel/**`）で `std` および `#[cfg(feature = "std")]` を禁止する。`fraktor-actor-kernel` の `no_std` 要件は確定・導入済みであり、CI の `check` ジョブにおける `thumbv7em-none-eabihf` 向け `cargo check`（`cargo check (no_std, thumbv7em)`）および `kernel-no-std` ジョブ（`tools/kernel-source-tests` による `no_std` kernel 単体試験）と合わせて強制している。
- **ファイルをまたぐ `cfg(test)` の例外**（上記「変えたもの」）により、kernel の sibling `*_test.rs`・`tests.rs` 内の `use std::...` は許容する。
