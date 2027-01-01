//! Cases for `lock-callback`: the shapes of PR #1258 and #1229 are reported,
//! and the same code that drops the guard first is not.

use std::{fs, path::PathBuf};

use syn_check::{layout::Layout, options::Options};

use std::time::Instant;
const SAMPLE: &str = "tests/ui/synthetic/lock-callback/crates/sample/src";
const STAGE_TIMER_KEYS: &str = "tests/ui/synthetic/lock-callback/crates/stream/kernel/src/stage_timer_keys.rs";

fn violations(file: &str) -> Vec<(usize, String)> {
  violations_at(&format!("{SAMPLE}/{file}"))
}

fn violations_at(path: &str) -> Vec<(usize, String)> {
  let options = Options { layout: Layout::Ng, rules: Some(vec!["lock-callback".to_string()]) };
  let report = syn_check::run(&[PathBuf::from(path)], &options).expect("run the checker");
  report.violations.iter().map(|violation| (violation.position.line, violation.message.clone())).collect()
}

fn lines(file: &str) -> Vec<usize> {
  violations(file).into_iter().map(|(line, _)| line).collect()
}

/// PR #1258：`contains` の `PartialEq`（19）、`head` の `cloned`（26）、`snapshot` の
/// `cloned`（33）。ガードは同じファイルの `fn lock(&self) -> MutexGuard<..>` が返す一時値。
/// ロックの中で `len` を読むだけの `size` は違反にならない。
#[test]
fn the_stash_buffer_of_pr_1258_is_reported() {
  let found = violations("stash_buffer_held.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![19, 26, 33]);
  assert!(found[0].1.contains("`contains`（`PartialEq` の実装）"), "{}", found[0].1);
  assert!(found[1].1.contains("`cloned`（`Clone` の実装）"), "{}", found[1].1);
}

/// 負の対照：同じ 3 つを、ロックの中では `Arc` を写すだけにし、T の実装はガードを
/// 落としてから呼ぶ形に直すと、何も報告しない。
#[test]
fn the_stash_buffer_that_releases_the_guard_first_passes() {
  assert_eq!(lines("stash_buffer_released.rs"), Vec::<usize>::new());
}

/// #1229：`let` で持ったガード（20）、`if let` の頭で作った一時のガード（26）、
/// `match` の頭で作った一時のガード（32、`wake_by_ref`）の下の wake を報告する。
/// `drop` で落とした後、文が終わった後、ブロックを出た後の wake は報告しない。
#[test]
fn waking_under_the_guard_of_issue_1229_is_reported() {
  let found = violations("task_waker.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![20, 26, 32]);
  assert!(found[0].1.contains("`Waker::wake`"), "{}", found[0].1);
  assert!(found[2].1.contains("`Waker::wake_by_ref`"), "{}", found[2].1);
}

/// PR #2458：封筒に型を尋ねる `with` の区間の中（25）とガードの下（29）の呼び出しを報告する。
/// 区間とガードの前に尋ねる形は報告しない。
#[test]
fn asking_an_envelope_for_its_type_under_a_lock_is_reported() {
  let found = violations("envelope_question.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![25, 29]);
  assert!(found[0].1.contains("`marker_type_id`（`MessageEnvelope` の実装）"), "{}", found[0].1);
  assert!(found[1].1.contains("`receive_timeout_type_id`（`MessageEnvelope` の実装）"), "{}", found[1].1);
}

/// 19：引数のクロージャ。24：フィールドが持つクロージャ。29：`for` の頭で作った一時の
/// ガードの下でのクロージャ（`for` の本体の間ずっと生きる）。37：`for_each` に渡す
/// クロージャ。41：引数の中で作った一時のガード（`write`）の下の呼び出し。
/// `push` に渡して持たせるだけ、ガードの後、`if` の条件だけの一時のガード、
/// その場で書いたクロージャは報告しない。
#[test]
fn closures_called_under_the_guard_are_reported() {
  assert_eq!(lines("callbacks.rs"), vec![19, 24, 29, 37, 41]);
}

/// 14：`K: Ord` の引数 `key` との `==`。19：同じ `key` との `cmp`。23：`V: Clone` の
/// `V` を返す関数の `clone`。`String` と `&str` の比較と、`Arc<u32>` を返す関数の
/// `clone` は、境界つきの型引数に当たらないので報告しない。
#[test]
fn trait_calls_are_judged_by_the_bounded_generics() {
  assert_eq!(lines("generic_bounds.rs"), vec![14, 19, 23]);
}

/// #1608：`self.sink` は `impl` の対象の構造体の欄で引く。`Caught` の `dyn` の欄への代入（11）は
/// 報告し、同じ名前でも `Counter` の `u32` の欄への代入（21・26）は報告しない。持ち主の分からない
/// `counter.sink`（31）は、今のとおり名前で引くので報告する。
#[test]
fn fields_read_on_self_are_looked_up_in_their_struct() {
  assert_eq!(lines("same_name_fields.rs"), vec![11, 31]);
}

/// #1606：型の情報を同じファイルから引く。11：構造体の型引数 `F: Fn()` を `impl` が `G` と
/// 書く。25：構造体の `where` 節の `F: FnMut()` と束ねたガード。35：構造体は縛らず `impl` の
/// `G: FnOnce()` が縛る。43・48：名前の無い欄 `self.0`（一時のガードと束ねたガード）。60：型の
/// 別名。73：型引数つきの別名の別名。86：親に `Fn()` を持つ trait。96：親の親。142：型引数つきの別名
/// `Slot<F>` の引数の `F: Fn()`。
///
/// 報告しないもの：`Clone` だけで縛った型引数（106）、`u32` の別名と閉包でない trait の欄（117・118）、
/// 局所のタプルの `pair.0`（124、`Tuple` の `0` と見なさない）、古い値をガードの外で落とす形（129）、
/// 別名 `Slot<T>` の中の `T` と同じ名前の、関係の無い型引数 `T: Fn()` がある `Slot<u32>`（152）。
#[test]
fn the_type_holes_of_issue_1606_are_reported() {
  let found = violations("type_holes.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![11, 25, 35, 43, 48, 60, 73, 86, 96, 142]);
  assert!(found[3].1.contains("`0` の古い値の `Drop`"), "{}", found[3].1);
  assert!(found[5].1.contains("`shared` の古い値の `Drop`"), "{}", found[5].1);
}

/// #1607：束ねたガードからメソッド呼び出しを経て書く（17、`as_mut().unwrap()`）と、`?` を経て
/// 書く（22、`get_mut(&key)?`）。#1849：ガードから借りて別の名前に束ねた参照への書き込み（52、
/// `let inner = slot.as_mut().unwrap()`。58、`entry(key).or_insert(..)`。88、ガードの中の欄を借りた
/// `&mut state.handler` で、借りるまでに通った欄 `handler` で引く）。`dyn` を持たない欄の同じ形（28）、束ねた名前そのものの付け替え
/// （33）、古い値をガードの外で落とす形（39）、ガードでない値への `!` の代入（46）、`dyn` を持たない欄から
/// 借りた参照への代入（64）、ガードから読んだ値（`len()`）を束ねた名前への代入（70）、`dyn` を持たない
/// 欄 `count` を借りた参照への代入（94）は報告しない。
#[test]
fn writes_through_a_method_call_on_a_bound_guard_are_reported() {
  let found = violations("written_through_method.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![17, 22, 52, 58, 88]);
  assert!(found[0].1.contains("`sink` の古い値の `Drop`"), "{}", found[0].1);
  assert!(found[1].1.contains("`sinks` の古い値の `Drop`"), "{}", found[1].1);
  assert!(found[2].1.contains("`sink` の古い値の `Drop`"), "{}", found[2].1);
  assert!(found[3].1.contains("`sinks` の古い値の `Drop`"), "{}", found[3].1);
  assert!(found[4].1.contains("`handler` の古い値の `Drop`"), "{}", found[4].1);
}

/// 型の別名は、使う所の型引数を別名の型引数の場所に置き換えて読む。46：別名 `T` そのもの。58：
/// `Wrapped<Box<dyn EventSink>>` の引数。報告しないもの：別名 `Slot<T>` の型引数 `T` は同じ名前の別名
/// `T` と取り違えない（14）、構造体の型引数 `T` は同じ名前の別名より先に効く（24）、別名の中で使わない
/// 型引数に渡した `dyn`（36）。24 段の別名の連鎖（94）は、別名ごとに一度だけ展開するので時間がかからない。
/// 107：省いた引数の既定の型 `T = Box<dyn EventSink>`（明示した `Defaulted<u32>` の 111 は報告しない）。
/// 125・129：const の型引数を先に持つ別名 `Array<const L: usize, T>` の `T` を、裸の `N` と `{ N }` の
/// どちらでも宣言の位置で引く。自分を既定の型に持つ別名（141）は既定の型の展開を止め、前の型引数を
/// すべて並べる既定の型の連鎖（179）は重ねずに読むので、どちらも時間がかからず報告しない。
#[test]
fn aliases_are_read_with_their_arguments_in_place() {
  let started = Instant::now();
  assert_eq!(lines("alias_shadowing.rs"), vec![46, 58, 107, 125, 129]);
  assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
}

/// #1848：`Clone` の判定も欄の宣言の型を代入の判定と同じ情報で読む。12：構造体の型引数 `T: Clone`
/// を `impl` が `U` と書く。20：名前の無い欄 `self.0`。32：型引数つきの別名 `Items<T>`。44：親に
/// `Clone` を持つ trait `Message`。72：別名 `Items<M>` の引数の `M: Clone`（別名の型引数の名前と違う）。
/// `Arc<T>` を写すだけの欄（54・62）と、別名の型引数と同じ名前の関係の無い `T: Clone` がある
/// `Items<Arc<U>>`（82）は報告しない。94・104：const の型引数を先に持つ構造体を `impl` が `Fixed<N, U>` と
/// 書くとき、`U` の境界を宣言の位置の `T`・`F` に渡す。116：別名の既定の型 `U = Vec<T>` は `T` を値で持つ。
#[test]
fn the_clone_holes_of_issue_1848_are_reported() {
  let found = violations("clone_holes.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![12, 20, 32, 44, 72, 94, 104, 116]);
  for (_, message) in &found[..6] {
    assert!(message.contains("`cloned`（`Clone` の実装）"), "{message}");
  }
  assert!(found[6].1.contains("`action` の古い値の `Drop`"), "{}", found[6].1);
  assert!(found[7].1.contains("`clone`（`Clone` の実装）"), "{}", found[7].1);
}

/// 既定の型の展開を止めるのは、同じ別名の同じ型引数へ戻るときだけ。`Pick` の `T` の既定の型 `Cached` の中の
/// `Pick<u32>` は、`U` の既定の型 `Box<dyn EventSink>` を読む。欄の並びがどちらでも、`Pick`（15）と
/// `Cached`（19）の両方への代入を報告する。
#[test]
fn a_default_stops_only_at_its_own_parameter() {
  assert_eq!(lines("alias_default_pick_first.rs"), vec![15, 19]);
  assert_eq!(lines("alias_default_cached_first.rs"), vec![15, 19]);
}

/// 既定の型は型引数ごとに一度だけ読む。どの既定の型も自分を引数なしで指す `Permuted`（10 個）と、既定の型が
/// 自分を引数を1つずつ増やして指す `Wide`（25 個）は、どちらも型引数の数に比例する手間で終わり、`dyn` を
/// 持たないので報告しない。
#[test]
fn defaults_are_read_once_per_parameter() {
  let started = Instant::now();
  assert_eq!(lines("alias_default_blowup.rs"), Vec::<usize>::new());
  assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
}

/// 既定の型の中で展開しない別名は、同じ名前の標準のコンテナとみなさない。`type Vec<T> = Arc<T>` の
/// ファイルの `Slot<T, U = Vec<T>>` は `T` を値で持たないので、`clone`（12）は報告しない。
#[test]
fn an_unexpanded_alias_is_not_the_container_it_names() {
  assert_eq!(lines("alias_container_shadowing.rs"), Vec::<usize>::new());
}

/// #2007：trait の境界は、同じ名前の別の trait でなく、mod の道・`self`・`super`・`use` で指す trait の
/// 親を読む。35：`closures::Callback: Fn()` で縛った型引数。50：`use super::closures::Callback as Handler`
/// で縛った型引数。71：`cloned::Message: Clone` の `cloned`。同じ名前の `plain::Callback`（25）と
/// `opaque::Message`（61）は、閉包の trait や `Clone` を親に持たないので報告しない。宣言の並びを入れ替えても
/// 同じ。
#[test]
fn trait_bounds_are_resolved_to_the_trait_they_name() {
  assert_eq!(lines("trait_identity_plain_first.rs"), vec![35, 50, 71]);
  assert_eq!(lines("trait_identity_closures_first.rs"), vec![35, 50, 71]);
}

/// 関数の本体の中の `use` は、mod の `use` を置き換えない。`holder` の `Handler` は mod の
/// `use super::closures::Callback as Handler` を指すので、20 の代入を報告する。同じ関数本体の中で
/// 局所 `use` が `Handler` を隠した `Local` の代入は外側の `Handler` へ解決せず報告しない。
#[test]
fn a_use_in_a_function_body_stays_in_the_body() {
  assert_eq!(lines("trait_identity_local_use.rs"), vec![20]);
}

/// A `use` directly inside an inline `mod` within a function body is
/// registered as an import of that `mod`. `use self::defs::Callback` in
/// `local` (19) and `use self::Callback as Debug` in `api` (38) resolve to
/// traits with `Fn()` as a supertrait and are reported. Meanwhile, `mod api`
/// inside the function does not shadow the outer `use std::fmt as api`, so
/// the assignment in `OuterHolder<T: api::Debug>` (50) is not reported.
#[test]
fn an_inline_mod_inside_a_function_registers_its_own_uses() {
  assert_eq!(lines("trait_identity_inline_mod.rs"), vec![19, 38]);
}

/// Supertrait resolution uses the scope where the trait was declared.
/// `Local: api::C` with a block-local `mod api { pub trait C {} }` and
/// `LocalUse: api::C` with a block-local `use self::plain as api` do not
/// follow the outer `use self::closures as api`, so lines 26 and 42 are not
/// reported. `LocalClosure: plain_api::C` resolves to the block-local
/// `mod plain_api { pub trait C: Fn() {} }`, so line 60 is reported.
#[test]
fn supertraits_resolve_in_the_declaring_block_scope() {
  assert_eq!(lines("trait_identity_supertrait_scope.rs"), vec![60]);
}

/// A `mod` declared inside a function body resolves from that block via its
/// position-tagged module segment without shadowing outer imports.
/// `Holder<T: local::Callback>` (14), `StructBoundHolder<T: local::Callback>`
/// (30), and `InnerHolder<T: api::Debug>` (46) are reported, while
/// `OuterHolder<T: api::Debug>` (57) resolves to `std::fmt::Debug` and is not.
#[test]
fn a_block_local_mod_resolves_inside_its_block_without_shadowing_outer_imports() {
  assert_eq!(lines("trait_identity_block_mod.rs"), vec![14, 30, 46]);
}

/// 先頭に `::` を持つ `use` と経路は外部 crate を指すので、同名のローカル `mod`（`mod std`）へ
/// 相対解決しない。`ViaUse` と `ViaPath` は報告せず、相対経路 `std::fmt::Debug` を使う 35 だけを報告する。
#[test]
fn leading_colon_paths_do_not_resolve_to_local_modules() {
  assert_eq!(lines("trait_identity_leading_colon.rs"), vec![35]);
}

/// 試験のファイル（`*_test.rs`）は対象外。
#[test]
fn test_files_are_out_of_scope() {
  assert_eq!(lines("lock_test.rs"), Vec::<usize>::new());
}

/// 既定の実行で動く（#1287）。
#[test]
fn the_rule_is_on_by_default() {
  assert!(syn_check::rule_ids().contains(&("lock-callback", true)));
}

/// main に入った StashBuffer の直しの形（`Arc<T>` と `Behavior<T>` を写すだけ）は報告しない。
/// フィールドの型が T を値で持たないこと（`VecDeque<Arc<T>>`、`Option<Behavior<T>>`）で決まる。
/// `Behavior<T>` を返す関数の `started.clone()` も、戻り値が T を値で持たないので報告しない。
#[test]
fn cloning_handles_to_the_generic_passes() {
  assert_eq!(lines("handle_clones.rs"), Vec::<usize>::new());
}

/// `RawLock` を実装する impl の `lock` と `try_lock` の本体（20・33 行目の `section()`）は
/// 対象外。閉区間ロックそのもので、`section` は I16 で利用者のコードを呼ばない kernel の
/// 閉包だから（オーナーの許可、`lock` は #1266、`try_lock` は #1287）。同じ impl の
/// `lock_twice`（25・26）、別の trait の `lock`（41）、固有の impl の `lock`（48）は対象のまま。
#[test]
fn only_the_section_bodies_of_a_raw_lock_impl_are_out_of_scope() {
  assert_eq!(lines("raw_lock.rs"), vec![25, 26, 41, 48]);
}

/// ガードを束ねる形の幅。13：ブロックが返すガード。18：if が返すガード。23：`&*` で
/// 借りて延びた一時のガード。28：`unwrap_or`。35：`drop` の後に代入で取り直したガード。
/// 43：同じ名前で隠した後の `drop` は後のガードだけを落とし、前のガードは生きている。
/// 50：値で隠した後の `drop(guard)` は値を落とすだけで、ガードは生きている。59：内側の
/// ブロックで隠した閉包の後の、引数の閉包。68：`&mut F`（`F: FnMut`）を渡す。内側の
/// ブロックの閉包そのもの（57）と、ブロックの中で落ちた一時のガードの後（73）、
/// 値を持たないパターン `Ok(_)` の後（81）、呼ばない閉包の中の代入の後（89）、括弧で呼ぶ閉包リテラル（95）、
/// 内側のブロックで代入して落としたガードの後（109）、ガードでない値を代入し直した後（116）は報告しない。
/// 100：`let _ = &*..` で借りて延びた一時のガード。122：借りた参照を `drop` しても、延びたガードは生きている。
/// 128：判じられない値（`result.or_else(..)`）を代入し直しても、ガードは生きているとみなす。
/// 135：閉包リテラルの束縛に外の関数を代入し直した後の呼び出し。141：`Err(..)` の中にガードがある値の代入。
/// 148：タプルのパターンで閉包リテラルの名前を隠した後の呼び出し。162：`for` のパターンで隠した名前の呼び出し。
/// 代入で借りた一時のガード（154）は文の終わりで落ちるので報告しない。
#[test]
fn guard_bindings_of_every_form_are_followed() {
  assert_eq!(lines("guard_forms.rs"), vec![13, 18, 23, 28, 35, 43, 50, 59, 68, 100, 122, 128, 135, 141, 148, 162]);
}

/// #868：差し替えた古い sink を、代入でガードの中で落とす（45、束ねたガード経由の 58、
/// 別のロックを取り直した束縛の 133、ブロックが返すガードの 138、`if` が返して `unwrap` したガードの 161）。
/// #1424：`with` の区間へ値で持ち込んだ閉包を `.is_ok()` で捨てる `register_held`（69）を報告し、
/// `.err()` で外へ返す `register_released`（77）は報告しない。引数の閉包を `with` の
/// 区間の中で呼ぶ（84）。`with` の区間の中の代入で、区間の引数が `dyn` の欄の場所なら古い値を
/// 区間の中で落とす（93、`is_none` の後の代入の 99 も）。区間の中で引数の閉包を、呼ぶメソッドに
/// 渡す（120）。ガードの下で `with` を呼ぶと、区間の中の呼び出しはガードの規則で1回だけ報告する
/// （154）。
///
/// 報告しないもの：古い値を取り出してガードや区間の外で落とす形（`set_sink_released`）、
/// `get_or_insert`、`dyn` を持たない欄への代入、束縛したガードそのものの付け替え
/// （`swap_guards`）、区間から取り出した値で閉包を呼ぶ形（`count_released`）、同じ名前の局所の
/// 閉包が引数を隠す呼び出し（`call_shadowed`）、`async` の本体の呼び出し（`call_later`）。
#[test]
fn values_dropped_or_closures_called_under_the_lock_are_reported() {
  let found = violations("dropped_under_guard.rs");
  assert_eq!(
    found.iter().map(|(line, _)| *line).collect::<Vec<_>>(),
    vec![45, 58, 69, 84, 93, 99, 120, 133, 138, 154, 161]
  );
  for index in [0, 1, 7, 8, 10] {
    assert!(found[index].1.contains("`event_sink` の古い値の `Drop`"), "{}", found[index].1);
  }
  assert!(found[2].1.contains("クロージャ `callback` の `Drop`"), "{}", found[2].1);
  assert!(found[3].1.contains("引数のクロージャ `count`"), "{}", found[3].1);
  assert!(found[4].1.contains("`sink_cell` の古い値の `Drop`"), "{}", found[4].1);
  assert!(found[5].1.contains("`sink_cell` の古い値の `Drop`"), "{}", found[5].1);
  assert!(found[6].1.contains("クロージャ `count`（引数に渡した先で呼ばれる）"), "{}", found[6].1);
  assert!(found[9].1.contains("クロージャ `count` を呼んでいます"), "{}", found[9].1);
}

/// Resolves structs and type aliases from the declaring module via module paths,
/// `self`, `super`, and `use` (#2014). Line 19 reports `sinks::Shared`, line 34
/// reports `Shared` imported via `use super::sinks::Shared` (not overwritten by
/// `counts::Shared = u32`), and line 48 reports `with_sink::Holder`'s `dyn` field,
/// while line 62 (`with_count::Holder`'s `u32` field) is not reported. Declaration
/// order does not change the result.
#[test]
fn structs_and_aliases_resolve_by_module_path() {
  assert_eq!(lines("struct_and_alias_identity.rs"), vec![19, 34, 48]);
  assert_eq!(lines("struct_and_alias_identity_reversed.rs"), vec![36, 52, 63]);
}

/// Edge cases for module-scoped struct and alias identity (#2014):
/// - Line 34 reports `fn_holder::Boxed<T: Fn()>` without reporting `plain_holder::Boxed<T>` (48).
/// - Line 71 reports qualified `impl with_sink::Holder` without reporting `impl with_count::Holder` (77).
/// - Line 87 resolves `sinks::Wrapped` inside `sinks::Slot<sinks::Wrapped>` to `sinks::Inner`, not root `u32`.
/// - Line 102 resolves renamed imports and group `self` in `use super::sinks::{self, Wrapped as SinkAlias}`.
/// - Lines 118 and 141 report `clone` on `vec_alias::Items<T>`, not on `arc_alias::Items<T>` (135, 146).
/// - Leading `::` (`::external::Shared`, 158) and block-local `use` shadowing (166) are not reported.
/// - Line 181 reports block-local `type LocalShared = Arc<dyn EventSink>` without colliding with
///   another block's `u32` alias (198) or a block-local `type Shared = u32` shadowing outer `Shared` (215).
/// - Associated type `T::Item` (240) on type parameter `T` does not expand `mod T { type Item = Arc<dyn EventSink>; }`.
/// - Line 256 reports `clone` when impl type parameter `Items` shares a name with field alias `data_shadow::Items`.
/// - Lines 283 and 305 resolve `a::Shared` regardless of import order when a value-namespace `a` shares the name.
#[test]
fn struct_and_alias_identity_edge_cases() {
  assert_eq!(lines("struct_and_alias_identity_edges.rs"), vec![34, 71, 87, 102, 118, 141, 181, 256, 283, 305]);
}

/// #1424（#1414 のシフトレフト）：利用者の閉包（`F: Fn..`、`impl Fn..`、`Box<dyn Fn..>`）を
/// 値で `LockCell::with` の閉包へ持ち込み、どれかの道で持たせも返しもしない形を報告する。
/// 73：`#1414` 修正前と同型（`register_drop` が `None` 腕で落とす）。
/// 92：ヘルパは返すが `with` の中の `.is_ok()` が捨てる。
/// 112：`with` の中の `match` の `None` 腕で落とす。
/// 137：`with` の中の早い `return` で落とす（`impl FnOnce`）。
/// 163：`Box<dyn FnOnce>` 引数を早い `return` で落とす。
/// 修正後の `register_return`（84）・`.err()`（101）・`match` の返却（126）・早い `return` の返却（151）・
/// 無条件の `push`（178）・参照（183）・持ち込まない（188）・シャドウ（196）は報告しない。
#[test]
fn closures_dropped_inside_with_section_are_reported() {
  let found = violations("section_closure_drop.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![73, 92, 112, 137, 163]);
}

// #1424 エッジケース回帰：修飾ヘルパ・`async fn`・型別名参照・呼出し結果・`let _ = ()`・
// 外側シャドウ・早期 `?`・`match` スクルーティニー・`.ok()` による `Err` 破棄・
// 区間内局所変数代入・同ファイル `push` 本体・`let _ = callback;` 場所読み。
#[test]
fn section_closure_drop_edge_cases() {
  assert_eq!(lines("section_closure_drop_edges.rs"), vec![75, 90, 103, 119, 136, 144, 149, 157]);
}

/// #2617: running a `Runnable` under a lock: a parameter by method (24) and by path (29), a field (34), and a
/// parameter in a `with` section (38).
#[test]
fn a_runnable_that_runs_under_a_lock_is_reported() {
  assert_eq!(runnables_held("`Runnable::run`"), vec![24, 29, 34, 38]);
}

/// #2617: `drop` under a lock of a parameter that is a `Runnable` (43) or a container of some (48), of a field
/// (53), and of a parameter in a `with` section, reported once (61).
#[test]
fn a_runnable_that_is_dropped_under_a_lock_is_reported() {
  assert_eq!(runnables_held("`Runnable` の `Drop`"), vec![43, 48, 53, 61]);
}

/// #2617: the type of a `Runnable` counts as foreign code for the two older checks: an assignment that
/// replaces one (68), also in a tuple (73), and a `with` section that keeps its argument on one path only (77).
#[test]
fn a_runnable_that_an_assignment_or_a_section_drops_is_reported() {
  assert_eq!(runnables_held("の古い値の `Drop`"), vec![68, 73]);
  assert_eq!(runnables_held("`with` の区間へ値で持ち込んだ"), vec![77]);
  assert_eq!(lines("runnable_held.rs").len(), 11);
}

/// Every violation of `runnable_held.rs` whose message names `what`.
fn runnables_held(what: &str) -> Vec<usize> {
  violations("runnable_held.rs")
    .into_iter()
    .filter(|(_, message)| message.contains(what))
    .map(|(line, _)| line)
    .collect()
}

/// #2617: nothing is reported for the same work after the guard is gone, for references to a `Runnable`
/// (`&Runnable`, `Vec<&Runnable>`, `Option<&Runnable>`, and an alias of one) that are dropped or replaced under
/// a lock, for another type with a `run`, for a bound on a trait named `Runnable`, and for a value that shadows
/// a `Runnable`.
#[test]
fn a_runnable_released_first_or_only_borrowed_passes() {
  assert_eq!(violations("runnable_released.rs"), Vec::new());
}

/// The lines of a fixture that end in `// reported`.
fn marked(file: &str) -> Vec<usize> {
  let source = fs::read_to_string(format!("{SAMPLE}/{file}")).expect("read the fixture");
  source.lines().enumerate().filter(|(_, line)| line.ends_with("// reported")).map(|(index, _)| index + 1).collect()
}

/// Checks that exactly the marked lines of `file` are reported, `expected` of them, and that each message names one
/// of `causes`.
fn assert_marked(file: &str, expected: usize, causes: &[&str]) {
  let found = violations(file);
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), marked(file), "{file}");
  assert_eq!(found.len(), expected, "{file}");
  for (line, message) in &found {
    assert!(causes.iter().any(|cause| message.contains(cause)), "{file}:{line}: {message}");
  }
  for cause in causes {
    assert!(found.iter().any(|(_, message)| message.contains(cause)), "{file}: nothing names {cause}");
  }
}

/// #3916: `==` with the `TimerKey` of a parameter and with that of a field, under a guard.
#[test]
fn timer_keys_that_are_compared_under_the_lock_of_issue_3916_are_reported() {
  assert_marked("actor_timers_held.rs", 3, &["`==`（`PartialEq` の実装）"]);
  assert_marked("actor_timers_released.rs", 0, &[]);
}

/// #3928: the comparisons in the list of the timers, and the lookups in a map that is declared with `TimerKey`, also
/// through an alias, when the key that is given is a local value.
#[test]
fn timer_keys_that_are_looked_up_under_the_lock_of_issue_3928_are_reported() {
  let causes = [
    "`==`（`PartialEq` の実装）",
    "`insert`（利用者の",
    "`contains`（利用者の",
    "`contains_key`（利用者の",
    "`get`（利用者の",
    "`remove`（利用者の",
    "`retain`（",
  ];
  assert_marked("stubbed_timers_held.rs", 9, &causes);
  assert_marked("stubbed_timers_released.rs", 0, &[]);
}

/// A key that is a generic bounded by `Hash`, `Eq` or `Ord`, under a guard and in a `with` section.
#[test]
fn generic_keys_that_are_looked_up_under_a_lock_are_reported() {
  let lookups = ["contains", "get", "get_mut", "get_key_value", "remove_entry", "entry", "remove", "insert"];
  let mut causes: Vec<String> = lookups.iter().map(|name| format!("`{name}`（利用者のキーの")).collect();
  causes.push("`==`（`PartialEq` の実装）".to_string());
  assert_marked("key_lookups_held.rs", 12, &causes.iter().map(String::as_str).collect::<Vec<_>>());
}

/// Plain keys, positions in a list, and the keys of a stream stage and of a remote timer, which are also named
/// `TimerKey`, run no code of the user. The crate group of the file, or the path as it is written, tells them apart.
/// The same file in another group is reported, because no `use` is followed (#1982).
#[test]
fn lookups_that_run_no_code_of_the_user_pass() {
  assert_marked("key_lookups_plain.rs", 0, &[]);
  assert_eq!(violations_at(STAGE_TIMER_KEYS), Vec::new());
  assert_marked("stage_timer_keys_elsewhere.rs", 2, &["`remove`（利用者の", "`==`（`PartialEq` の実装）"]);
}

/// A map behind a local name is not followed to its field, through a `let` or an assignment (#1982). The key that is
/// given in the call decides.
#[test]
fn a_lookup_through_a_local_name_is_judged_by_its_key() {
  assert_marked("lookups_through_a_name.rs", 2, &["`get`（利用者の"]);
}

/// A call on a list, an array or a map of maps is no lookup in the maps, also through an alias. One on a wrapper of a
/// map is.
#[test]
fn a_container_of_maps_is_not_one_of_them() {
  assert_marked("maps_in_containers.rs", 1, &["`remove`（利用者の"]);
}

/// In a `with` section, a parameter of the closure, of an inner closure or a `let` that hides a parameter of the
/// function is not judged by the bounds of that parameter.
#[test]
fn a_hidden_parameter_is_not_judged_in_a_section() {
  assert_marked("shadowed_in_section.rs", 2, &["`==`（`PartialEq` の実装）"]);
}

/// #1745 and #1229: what is reported under a guard is reported in a `with` section too.
#[test]
fn user_calls_in_a_section_are_reported_as_under_a_guard() {
  let causes = [
    "`Waker::wake`",
    "`Waker::wake_by_ref`",
    "`cloned`（`Clone` の実装）",
    "`contains`（`PartialEq` の実装）",
    "`<`（`PartialOrd` の実装）",
    "`binary_search`（`Ord` の実装）",
  ];
  assert_marked("section_user_calls.rs", 6, &causes);
  assert_marked("section_user_calls_released.rs", 0, &[]);
}

/// `publish`, `report_failure` and `report_dispatch_failure` under a guard, in the arm of a `match` whose head makes
/// one, and in a `with` section, called as a method and through a path.
#[test]
fn publications_under_a_lock_are_reported() {
  assert_marked("publication_held.rs", 5, &["`publish`（", "`report_failure`（", "`report_dispatch_failure`（"]);
  assert_marked("publication_released.rs", 0, &[]);
}

/// #3985: a slot that the caller has reserved is no guard, so a log entry that leaves while it is taken passes.
#[test]
fn the_log_of_a_reserved_lease_slot_of_issue_3985_passes() {
  assert_marked("lease_slot_log.rs", 0, &[]);
}
