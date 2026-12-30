//! 宛先・名前・応答の型を、送る型に結びつけて使う書き方。
//!
//! 文字列で指定する [`Ctx::call`] などと通信の中身は同じで、混ぜて使える。

use serde::{Serialize, de::DeserializeOwned};

use crate::{CallError, Ctx, Service, TxError};

/// サービス名。サービスの一覧を enum で作り、それに実装する。
pub trait ServiceName: Sync {
    fn name(&self) -> &'static str;
}

/// 返事のある要求。[`Ctx::request`] で送り、[`Service::serve`] で受ける。
pub trait Rpc: Serialize + DeserializeOwned + Send + Sync + 'static {
    const SERVICE: &'static dyn ServiceName;
    const OP: &'static str;
    /// 届く返事。断ることがあるなら `Result<Account, Refusal>` の形にする。
    type Res: Serialize + DeserializeOwned + Send + 'static;
    /// 処理がうまくいったときの型。`Res` が `Result<T, E>` なら `T`、それ以外は `Res`。
    type Value: Send + 'static;
    /// 処理の失敗。`Res` が `Result<T, E>` なら `Fail<E>`、それ以外は `anyhow::Error`。
    type Fail: TxError + 'static;

    /// 処理の結果を、届ける返事にする。内部の問題なら `Err`。
    fn settle(result: Result<Self::Value, Self::Fail>) -> anyhow::Result<Self::Res>;
    /// 届いた返事を、処理の結果の形に戻す。
    fn open(res: anyhow::Result<Self::Res>) -> Result<Self::Value, Self::Fail>;
}

/// 永続ジョブ。[`Ctx::submit`] で送り、[`Service::serve_job`] で受ける。
pub trait Job: Serialize + DeserializeOwned + Send + Sync + 'static {
    const SERVICE: &'static dyn ServiceName;
    const OP: &'static str;
}

/// イベント。[`Ctx::publish`] で出し、[`Service::subscribe`] で受ける。
pub trait Event: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// 全サービスで共通の名前。`example.counted` のようにサービス名を付ける。
    const TOPIC: &'static str;
    /// true なら、落ちているサービスにも起動後に届く(`emit_durable` と同じ)。
    const DURABLE: bool = false;
}

impl Ctx {
    /// [`Rpc`] を送り、返事を待つ。待ち時間を変えるなら [`Ctx::call_timeout`] を使う。
    pub async fn request<R: Rpc>(&self, req: &R) -> Result<R::Res, CallError> {
        self.call(R::SERVICE.name(), R::OP, req).await
    }

    /// [`Job`] を送る。
    pub async fn submit<J: Job>(&self, job: &J) -> Result<(), CallError> {
        self.send(J::SERVICE.name(), J::OP, job).await
    }

    /// [`Event`] を出す。
    pub async fn publish<E: Event>(&self, event: &E) -> Result<(), CallError> {
        if E::DURABLE {
            self.emit_durable(E::TOPIC, event).await
        } else {
            self.emit(E::TOPIC, event).await
        }
    }
}

impl Service {
    /// [`Rpc`] を受ける。返事が `Result<Account, Refusal>` なら `Answer<Account, Refusal>` を、
    /// 断ることがなければ `anyhow::Result<Account>` を返す。
    ///
    /// # Panics
    /// 別のサービス宛ての型を渡した場合。
    pub fn serve<R, F, Fut>(&mut self, f: F) -> &mut Self
    where
        R: Rpc,
        F: Fn(Ctx, R) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R::Value, R::Fail>> + Send + 'static,
    {
        self.assert_mine(R::SERVICE, R::OP);
        self.handle(R::OP, move |ctx, req| {
            let result = f(ctx, req);
            async move { R::settle(result.await) }
        })
    }

    /// [`Job`] を受ける。`Err` で再配送。
    ///
    /// # Panics
    /// 別のサービス宛ての型を渡した場合。
    pub fn serve_job<J, F, Fut>(&mut self, f: F) -> &mut Self
    where
        J: Job,
        F: Fn(Ctx, J) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.assert_mine(J::SERVICE, J::OP);
        self.handle_job(J::OP, f)
    }

    /// [`Event`] を受ける。`DURABLE` なら `Err` で再配送。
    pub fn subscribe<E, F, Fut>(&mut self, f: F) -> &mut Self
    where
        E: Event,
        F: Fn(Ctx, E) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        if E::DURABLE {
            self.on_durable_event(E::TOPIC, f)
        } else {
            self.on_event(E::TOPIC, f)
        }
    }

    #[doc(hidden)]
    pub fn assert_mine(&self, service: &dyn ServiceName, op: &str) {
        let service = service.name();
        assert!(
            service == self.name(),
            "{service}.{op} is not for {}",
            self.name()
        );
    }
}
