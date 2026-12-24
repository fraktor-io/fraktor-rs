# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Hub（MergeHub・BroadcastHub・PartitionHub）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SHB-001 @EARS-SHB-001 @status:reverse-draft
  シナリオ: MergeHub が2つの生産者の要素を1つの消費者へ流す
    前提 MergeHub の消費者が稼働している
    もし 2つの生産者が materialize され、登録が処理されて要素を送り、一方が完了する
    ならば 消費者は要素を受け取り、完了した生産者は登録から外れる

  @SCN-SHB-002 @EARS-SHB-001 @EARS-SHB-003 @status:reverse-draft
  シナリオ: 総バッファが満杯の間の新しい生産者は即座に取り消され、排水は空になってから完了する
    前提 MergeHub の総バッファが要素で満杯である
    もし 新しい生産者を materialize し、排水を始め、要素を読み切って生産者が完了する
    ならば 新しい生産者は登録されず、ハブは空になった後に完了する

  @SCN-SHB-003 @EARS-SHB-002 @status:reverse-draft
  シナリオ: MergeHub の消費者が取り消すと登録待ちを含む生産者が取り消される
    前提 MergeHub に登録済みの生産者と Register がまだ処理されていない生産者がいる
    もし 消費者が取り消す
    ならば どちらの生産者も取り消され、バッファの要素は捨てられる

  @SCN-SHB-011 @EARS-SHB-012 @status:reverse-draft
  シナリオ: MergeHub の生産者は自分のバッファが満ちると止まり、半分が読まれてから再開する
    前提 MergeHub に登録済みの生産者がいて、生産者ごとのバッファが3要素である
    もし 生産者が3要素を送り、消費者が1要素ずつ読む
    ならば 生産者は2要素が読まれるまで次を送れず、読まれると2要素を送れる

  @SCN-SHB-004 @EARS-SHB-004 @EARS-SHB-005 @EARS-SHB-007 @status:reverse-draft
  シナリオ: BroadcastHub で最も遅い消費者が速さを決める
    前提 BroadcastHub に2つの消費者が登録され Initialize を受けている
    もし 上流が要素を出し、速い消費者だけが先に読む
    ならば 先頭は遅い消費者の位置に留まり、遅い消費者がバッファの半分を読んだと知らせるまで、満杯のハブは上流から受け取らない

  @SCN-SHB-005 @EARS-SHB-006 @status:reverse-draft
  シナリオ: BroadcastHub の完了と失敗が登録待ちと後から来た消費者に届く
    前提 BroadcastHub に稼働中の消費者と登録待ちの消費者がいる
    もし 上流が完了して消費者が読み切りハブが止まった後に新しい消費者が来るか、上流が失敗する
    ならば どの消費者も同じ完了か失敗を受け取る

  @SCN-SHB-006 @EARS-SHB-005 @status:reverse-draft
  シナリオ: BroadcastHub で登録と取り消しが重なっても新しい消費者は先頭から読む
    前提 BroadcastHub の消費者が1つ稼働し、別の消費者の登録が処理待ちである
    もし 稼働中の消費者が取り消した後に登録が処理される
    ならば 新しい消費者は動いた先頭から読み始める

  @SCN-SHB-007 @EARS-SHB-008 @EARS-SHB-009 @status:reverse-draft
  シナリオ: PartitionHub が保留の要素も partitioner に通して、選ばれた消費者へ配り、負の添字を捨てる
    前提 PartitionHub に消費者がいないまま、要素が2つ届いている
    もし 1つ目の消費者が登録され、その後に別の消費者への要素と負の添字の要素が届く
    ならば 保留の要素は選ばれた消費者へ順に渡り、負の添字の要素は捨てられる

  @SCN-SHB-008 @EARS-SHB-009 @status:reverse-draft
  シナリオ: PartitionHub の消費者が外れるとそのキューは消える
    前提 PartitionHub に消費者が2つあり、1つのキューに要素がある
    もし その消費者が外れる
    ならば キューの要素は配られずに空きになり、残りの消費者は次の要素を受け取る

  @SCN-SHB-009 @EARS-SHB-010 @status:reverse-draft
  シナリオ: PartitionHub の失敗が登録中の消費者と後から来た消費者に届く
    前提 PartitionHub の消費者のキューに読み残しの要素がある
    もし 上流が失敗し、その後に新しい消費者が来る
    ならば どの消費者も同じ失敗で終わり、このモデルでは読み残しの要素を飛ばす（原典は飛ばす場合があると定める）

  @SCN-SHB-010 @EARS-SHB-011 @status:reverse-draft
  シナリオ: PartitionHub の正常完了では消費者が読み残しを読み切ってから完了する
    前提 PartitionHub の消費者のキューに読み残しの要素がある
    もし 上流が完了し、消費者が残りを読み、止まった後に新しい消費者が来る
    ならば 消費者は残りの要素を受け取ってから完了し、後から来た消費者は即座に完了する

  @SCN-SHB-013 @EARS-SHB-014 @status:reverse-draft
  シナリオ: partitioner が登録されていない消費者を選ぶと PartitionHub は止まる
    前提 PartitionHub に登録済みの消費者がいる
    もし partitioner が登録されていない識別子を返すか、例外を投げる
    ならば ハブはその誤りで失敗し、登録済みの消費者と後から来た消費者は完了する

  @SCN-SHB-014 @EARS-SHB-015 @status:reverse-draft
  シナリオ: PartitionHub は決めた数の消費者がそろうまで上流から受け取らない
    前提 startAfterNrOfConsumers が2の PartitionHub に消費者が1つだけ登録されている
    もし 2つ目の消費者が登録される
    ならば 2つ目の登録が処理されるまでハブは要素を求めず、その後に求める

  @SCN-SHB-017 @EARS-SHB-025 @status:reverse-draft
  シナリオ: ハブの返事の前に去った消費者は PartitionHub に残る
    前提 PartitionHub に消費者が登録され、ハブが返事をする前に去っている
    もし 別の消費者が登録され、去った消費者へ行く要素が届く
    ならば partitioner は両方の消費者を見せられ、要素は去った消費者のキューに残る

  @SCN-SHB-015 @EARS-SHB-016 @status:reverse-draft
  シナリオ: 片付けずに消えた生産者と消費者をハブは待たない
    前提 MergeHub に生産者が、BroadcastHub と PartitionHub に消費者が2つずつ登録されている
    もし 生産者か消費者の1つが、終わりを告げずに消える
    ならば 排水は完了し、残りの消費者は要素を受け取り続ける

  @SCN-SHB-016 @EARS-SHB-017 @status:reverse-draft
  シナリオ: 片付けずに消えたハブは登録中と登録待ちの相手を完了させる
    前提 ハブに登録済みの相手と登録待ちの相手がいる
    もし ハブが、終わりを告げずに消える
    ならば どの相手も完了する

  @SCN-SHB-018 @EARS-SHB-018 @status:reverse-draft
  シナリオ: BroadcastHub が指定した数の消費者を待って始まる
    前提 BroadcastHub が2つの消費者を待つように作られ、上流が要素を用意している
    もし 1つ目の消費者が登録され、その後に2つ目の消費者が登録される
    ならば 2つ目が登録されるまでハブは要素を受け取らず、その後は両方の消費者が最初の要素から受け取る

  @SCN-SHB-019 @EARS-SHB-019 @status:reverse-draft
  シナリオ: 待っている MergeHub は次の知らせで起き、求められた数だけ渡す
    前提 MergeHub の消費者が1要素を求め、キューが空である
    もし 生産者が登録し、要素を2つ送る
    ならば ハブは一度起きて1つ目の要素だけを渡し、2つ目は次の要求まで待つ

  @SCN-SHB-020 @EARS-SHB-020 @status:reverse-draft
  シナリオ: MergeHub の生産者はハブが登録を読む前から要素を送る
    前提 生産者ごとのバッファが2要素の MergeHub がまだ動いていない
    もし 生産者が materialize され、要素を2つ送り、その後にハブが動く
    ならば 要素はキューで待ち、消費者は求めた数だけ送られた順に受け取る

  @SCN-SHB-021 @EARS-SHB-021 @status:reverse-draft
  シナリオ: 生産者のいない MergeHub の排水は要求がなくても完了する
    前提 MergeHub に生産者がいない
    もし 排水を始める
    ならば 消費者は要素を求めなくても完了を受け取り、後から来た生産者は取り消される

  @SCN-SHB-022 @EARS-SHB-022 @status:reverse-draft
  シナリオ: PartitionHub の完了の後に来た消費者は、ハブが開いている間は待つ
    前提 PartitionHub の上流が完了し、消費者のキューに読み残しの要素がある
    もし 新しい消費者が登録され、先の消費者が残りを読み切る
    ならば 先の消費者は完了し、新しい消費者は要素も完了も受け取らない

  @SCN-SHB-023 @EARS-SHB-023 @status:reverse-draft
  シナリオ: PartitionHub の partitioner は消費者ごとの待ちの数を見る
    前提 PartitionHub に消費者が2つあり、1つ目を2つの要素が待っている
    もし 次の要素が届く
    ならば partitioner は1つ目に2つ、2つ目に0個の要素が待つと知らされる

  @SCN-SHB-024 @EARS-SHB-008 @EARS-SHB-024 @status:reverse-draft
  シナリオ: 満杯だった PartitionHub は、半分まで読まれるか次の消費者が来るまで求めない
    前提 バッファが3要素の PartitionHub が満杯である
    もし 消費者が要素を1つずつ読む
    ならば 1つ目ではハブは求めず、読む前の合計がバッファの半分（切り上げ）である2つ目で上流へ求める
