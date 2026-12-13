# inline-qualified-path（#2265、旧 lint なし）

関数シグネチャ・型・式・パターン・トレイト境界・`impl` 対象・マクロ呼び出しパス等に直接書かれたインライン完全修飾パス（例：`core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError>`）を禁止し、ファイルまたはモジュール冒頭の `use` 宣言でインポートした短い名前で参照させるルールである。

## 何を違反にするか

`use` 宣言・`extern crate`・属性（`#[...]`）・可視性指定（`pub(in ...)`）・マクロ本体（`macro_rules!` やマクロ呼び出しのトークン列）を除いた `syn::Path` に対して、次のいずれかを違反とする。

1. **先頭 `::` 付きパス**（例：`::core::result::Result`、`::std::sync::Arc`）
2. **クレートルート起点の 2 セグメント以上のパス**（`core::*`、`alloc::*`、`std::*`、`crate::*`、`fraktor_*::*`）
   - 例：`core::result::Result`、`core::mem::take`、`alloc::format`、`std::sync::Arc::new`、`crate::kernel::actor::supervision::ActorError`、`fraktor_actor_kernel::kernel::actor::supervision::ActorError`、`fraktor_actor_port::define_execution_host!`
3. **2 段以上のモジュール階層を直接たどる 3 セグメント以上のパス**（先頭 2 セグメントがどちらも小文字または `_` 始まりのモジュール名であり、`Self`・`super`・`self` ではないもの）
   - 例：`kernel::actor::supervision::ActorError`、`tokio::time::timeout`、`tokio::runtime::Builder::new_current_thread`、`serde::de::Visitor`

`<T as Trait>::Assoc` のような qualified path（`QSelf`）では、`qself.ty` を通常どおり検査したうえで、トレイトパス部（`segments[..qself.position]`）だけを上の基準で判定する。したがって `<T as core::fmt::Debug>::fmt` は違反になるが、`<T as fmt::Debug>::fmt` や `<T as Trait>::Item` は違反にならない。

## 許可する妥当な利用（誤検知しないもの）

- `use` 宣言・`extern crate` 宣言
- 属性（`#[derive(core::fmt::Debug)]`、`#[cfg(...)]`、`#[doc = ...]` など）
- 可視性制限のパス（`pub(in crate::kernel)`、`pub(super)`）
- `macro_rules!` 定義本体およびマクロ呼び出し引数内のトークン（`$crate::...` や衛生パス `::core::...`）
- 慣用的な 2 セグメント修飾（`fmt::Result`、`io::Result`、`Arc::clone`、`Option::None`、`Ordering::SeqCst`、`Duration::from_secs`、`String::from`、`Vec::new`、`Self::...`、`super::...`）
- 1 段モジュール修飾 + 型/列挙型 + 関連項目/バリアントの 3 セグメント（例：`io::Error::other`、`mpsc::TryRecvError::Empty`、`thread::Builder::new`）
- 型または関連型起点のパス（例：`Self::Item::default`、`T::Assoc::new`）

## 対象ファイル

`crates/` の本番 `src/` だけでなく、**`tests/`・`examples/`・`benches/` および `*_test.rs`・`*_tests.rs`・`tests.rs` もすべて検査対象に含める**（`use-placement` のようなパス除外は行わない）。

## 例外規定と抑制

抑制の手段は無い（#1044）。`syn-check:` のコメントはそれ自体が違反になる。

## 既知の限界

- マクロ展開後のトークン列（マクロ呼び出し引数の中を含む）は検査しない（`syn-check` 全体の前提と同じ）。
- 型解決を行わないため、モジュール名と型名の区別は Rust の命名規約（先頭が ASCII 小文字または `_` かどうか）による構文判定である。

## 既定の有効化

#2265 で追加し、最初から既定で有効（`default_enabled() == true`）である。
