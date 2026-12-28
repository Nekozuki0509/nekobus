# 実装中に決めたこと

- NATS の subject・stream 名の形は元の共通ライブラリのまま。先頭のプロジェクト名は `Service::prefix` で決める(`bots` にすると元と同じ名前)。中身の形式は postcard から MessagePack に変えた(自己記述形式でないと `serde_json::Value` などを送れず、項目の追加にも弱いため)。元の共通ライブラリを使うサービスとは混在できない。
- ハンドラの第1引数は `async_nats::Client` ではなく `Ctx`。
- 自分宛ての `call` は通信路を通さず直接実行する(起動前でも呼べる)。
- `call` の標準の待ち時間は10秒。
- 読めないジョブは再配送せず破棄する。
- `ordered_jobs()` はサービスのジョブ全体に効く(consumer の `max_ack_pending = 1`)。
- プロセス内通信のイベントは、`run` の前でも登録済みのハンドラに届く。
- `Rpc` などの宛先は `&'static dyn ServiceName`。サービスの一覧(enum)は使う側のプロジェクトにあり、`nekobus` からは見えないため。
- 永続イベントかどうかは `Event::DURABLE` で型に決める。出す側と受ける側で食い違うと、エラーにならず届かないため。
- crates.io には公開しない(`publish = false`)。
