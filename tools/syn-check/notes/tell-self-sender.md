# tell-self-sender（#1845、旧 lint なし）

`tell` と `send_message` の送り手に、宛先そのものを渡す形を違反にする。

## なぜ要るか

原典で actor の外から `!` を呼ぶと、送り手は `Actor.noSender` になり、受け手の `sender()` はその系の dead letters になる。fraktor の `ActorRef::tell(message, sender)` は送り手を必ず取るので、書き手は手近な参照（宛先自身）を渡しがちだった。同じ形の bug が3件、別々の PR で入り、試験の支えの2か所も同じ形だった。

| bug | 直す前のコミット | 箇所 |
|---|---|---|
| #1810 | `aab6865a0` | `event_stream_bus.rs:177`・`actor_event_bus.rs:202`・`executor_value.rs:1076`・`fsm_handle.rs:224・434` |
| #1844 | `115fd32e0` | `event_stream.rs:425`（`logger.tell(InitializeLogger::new(..), logger.clone())`） |
| #1927 | `e0d2a6d05` | `executor_value.rs:7058`（`let sender = reply_to.clone(); reply_to.send_message(message, sender)`） |
| #259 | `e0d2a6d05` | `test_fsm_ref_value.rs:633`（#1980 で直した） |

この規則は、上の直す前の木をそのまま検査すると全箇所を報告する（`tests/tell_self_sender.rs` の `forbidden.rs` は、その一部を写したもの）。

## 何を違反にするか

- メソッド名が `tell` か `send_message` で、引数が2つの呼び出し。
- 送り手の式が、宛先の式と同じとき。`&` と括弧と末尾の `.clone()` は外して比べる。
- 送り手が、同じ関数の閉じていないブロックで `let s = <宛先>(.clone())?;` と束ねた名前のときも同じとみなす。束ねは `let`（型の注釈があってもよい）と代入（`sender = reply_to;`）で、束ねごとに別の同一性を持つ。同じ名前を束ね直しても、前の束ねから作った別名は前の参照先のままである。別名になるのは、名前か、名前を基にした欄（`&` と `.clone()` はつけてよい）と、`dead_letters()` の呼び出しを束ねたときだけである。呼び出しの結果の欄（`spawn_holder().actor`）は毎回別の参照なので別名にしない。`dead_letters()` はどこから呼んでも（`context.system().dead_letters()`）noSender のまま別名になる。分岐（`if`・`match` の腕）はそれぞれ分岐の前の環境から読み、合流の後は全部の道で同じ別名だけを残す（2つの名前がどの道でも同じ参照なら、合流の後も同じ参照とみなし、どの道でも dead letters なら dead letters のままにする）。`if` の条件と `while` の条件は必ず1回は走るので、そこでの代入は両方の分岐と後に届く。`while` の条件は本体の後にもう一度読む。`&&` と `||` の右辺は走らないかもしれない側として読む。同じ呼び出しは1回だけ報告する。回らないかもしれない本体（`for`・`while`・`loop`）は、回らなかった道と合わせる。閉包の中の代入は、閉包の後に届かない。`let a = system.spawn(p); let b = system.spawn(p);` の `a` と `b` は別のアクターなので同じとみなさない。`for`・`match` の腕・`if let`・`while let`・閉包の引数で束ね直した名前は、その本体の中でだけ別名でない。本体を出ると外の別名に戻る。関数の引数はその関数の中だけで効く。`let` の名前は自分の初期化式の中ではまだ束ねられていない（`let sender = sender;` は外の別名を引き継ぐ）。

直し方は、原典が noSender なら `recipient.no_sender()`（`ActorRef::no_sender`）を渡す。原典の送り手が別にあるなら（#1927 は停止したアクター自身）、その参照を渡す。

## 違反にしないもの

- 宛先が dead letters のとき（式の最後が `dead_letters` の欄か `dead_letters()` の呼び出し）。fraktor の noSender は系の dead letters なので（`ActorRef::no_sender`）、dead letters が自分を送り手にするのは noSender そのものである。原典も `provider.deadLetters ! message` を noSender で送る（`pattern/AskSupport.scala:617,628`、v2.0.0）。
- 試験・ベンチ・example のファイル。試験で宛先に自分を送り手として渡すのは、noSender の代わりではない。

## 既知の限界

- 名前解決をしないので、別の関数を経て同じ参照を得た形（`let s = recipient_of(x)` と `recipient_of(x).tell(m, s)` 以外）や、構造体の欄を経た形は見ない。
- `tell` という名前の別の型のメソッドも対象になる。引数が2つで送り手が宛先と同じ形に限るので、今のコードで誤検出は無い。
