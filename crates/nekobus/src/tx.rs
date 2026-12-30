//! 依頼する側が持つトランザクション。受ける側は `nekobus-db` の `serve_tx`。
//!
//! 1. 使うサービスすべてで、名前順に開く(順番を揃えて、互いに待ち合う形を防ぐ)
//! 2. 依頼を1つずつ送る。1つでも失敗したら、全部取り消す
//! 3. 1つのサービスだけなら、そのまま確定する。複数なら、名前順で最初のサービスに全体の内容を渡して確定を任せる。
//!    そのサービスは内容を自分の変更と一緒に保存するので、途中で誰が落ちても残りを完了できる

use std::{
    collections::{BTreeMap, HashMap},
    hash::BuildHasher,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context as _, anyhow, bail};
use futures::future::join_all;

use crate::{CallError, Ctx, Rpc, ServiceName, TxError, codec};
use wire::*;

/// 受ける側とのやり取り。
#[doc(hidden)]
pub mod wire {
    use serde::{Deserialize, Serialize};

    pub const BEGIN: &str = "__tx.begin";
    pub const RUN: &str = "__tx.run";
    pub const PING: &str = "__tx.ping";
    pub const COMMIT: &str = "__tx.commit";
    pub const CANCEL: &str = "__tx.cancel";
    pub const STATUS: &str = "__tx.status";
    pub const FINISH: &str = "__tx.finish";

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Begin {
        pub id: String,
        /// 他の書き込みを待たせる(複数のサービスを使うとき)
        pub exclusive: bool,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Begun {
        Ready,
        Busy,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Run {
        pub id: String,
        pub step: Step,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Step {
        pub op: String,
        pub payload: Vec<u8>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum Ran {
        Done(Vec<u8>),
        /// 断った。中身は返事と同じ形
        Refused(Vec<u8>),
        Failed(String),
        Conflict,
        Gone,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Commit {
        pub id: String,
        pub plan: Option<Plan>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Committed {
        Done,
        /// 確定したが、まだ終わっていないサービスがある(後で必ず続ける)
        Pending(Vec<String>),
        Conflict,
        Gone,
        /// 確定できたか分からない
        Unknown(String),
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Status {
        Open,
        Done,
        Unknown,
    }
    /// 複数のサービスにまたがるときの、全体の内容。
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Plan {
        pub id: String,
        /// 依頼したサービス
        pub from: String,
        pub parts: Vec<Part>,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Part {
        pub service: String,
        pub steps: Vec<Step>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Finished {
        Done,
        /// やり直そうとしたが断られた
        Refused(String),
        Retry(String),
    }
}

/// ぶつかったときにやり直す回数。
const RETRIES: u32 = 20;
/// 依頼の来ないサービスに、まだ続いていると知らせる間隔。
const KEEP: Duration = Duration::from_secs(2);
const COMMIT_TIMEOUT: Duration = Duration::from_secs(20);

/// [`Ctx::transaction`] で使うサービス。1つか、配列。
pub trait Participants {
    fn names(self) -> Vec<String>;
}
impl<S: ServiceName> Participants for S {
    fn names(self) -> Vec<String> {
        vec![self.name().to_string()]
    }
}
impl<S: ServiceName, const N: usize> Participants for [S; N] {
    fn names(self) -> Vec<String> {
        self.iter().map(|s| s.name().to_string()).collect()
    }
}

/// 実行中のトランザクション。[`Ctx::transaction`] の処理に渡される。
#[derive(Clone)]
pub struct Transaction(Arc<Inner>);

struct Inner {
    ctx: Ctx,
    id: String,
    services: Vec<String>,
    /// 依頼の順番を1列にする
    turn: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    steps: BTreeMap<String, Vec<Step>>,
    /// 開いているサービスと、最後に話した時刻
    open: HashMap<String, Instant>,
    dead: Option<Dead>,
}

#[derive(Clone, Copy, PartialEq)]
enum Dead {
    Retry,
    Failed,
}

enum Stop<E> {
    /// 何も書き込まれていないので、最初からやり直せる
    Retry(&'static str),
    Failed(E),
}

impl Transaction {
    /// 依頼を1つ実行する。断られるか失敗すると `Err` になり、全体が取り消される。
    pub async fn request<R: Rpc>(&self, req: &R) -> Result<R::Value, R::Fail> {
        R::open(self.run::<R>(req).await)
    }

    async fn run<R: Rpc>(&self, req: &R) -> anyhow::Result<R::Res> {
        let inner = &self.0;
        let service = R::SERVICE.name();
        let label = format!("{service}.{}", R::OP);
        if !inner.services.iter().any(|s| s == service) {
            bail!("{label} は使えません。transaction の1つ目の引数に、このサービスを足してください");
        }
        let _turn = inner.turn.lock().await;
        if inner.state.lock().unwrap().dead.is_some() {
            bail!("{label}: トランザクションは、すでに取り消されています");
        }
        let step = Step { op: R::OP.to_string(), payload: codec::to_vec(req)? };
        let run = Run { id: inner.id.clone(), step: step.clone() };
        let ran = inner.ctx.call::<Ran>(service, RUN, &run).await;
        let (dead, result) = match ran {
            Ok(Ran::Done(bytes)) => {
                let result = codec::from_slice(&bytes).map_err(Into::into);
                let mut state = inner.state.lock().unwrap();
                state.steps.entry(service.to_string()).or_default().push(step);
                state.open.insert(service.to_string(), Instant::now());
                (result.is_err().then_some(Dead::Failed), result)
            }
            Ok(Ran::Refused(bytes)) => {
                let result = codec::from_slice(&bytes).map_err(Into::into);
                (Some(Dead::Failed), result)
            }
            Ok(Ran::Failed(e)) => {
                (Some(Dead::Failed), Err(CallError::Internal(format!("{label}: {e}")).into()))
            }
            Ok(Ran::Conflict) => (Some(Dead::Retry), Err(anyhow!("{label}: 他の書き込みとぶつかりました"))),
            Ok(Ran::Gone) => (Some(Dead::Failed), Err(gone(service))),
            Err(e) => (Some(Dead::Failed), Err(e.into())),
        };
        if dead.is_some() {
            inner.state.lock().unwrap().dead = dead;
            return result;
        }
        self.keep().await;
        result
    }

    /// 長く話していないサービスが、期限切れで取り消さないようにする。
    async fn keep(&self) {
        let quiet: Vec<String> = {
            let state = self.0.state.lock().unwrap();
            state.open.iter().filter(|(_, at)| at.elapsed() > KEEP).map(|(s, _)| s.clone()).collect()
        };
        join_all(quiet.iter().map(|s| self.ping(s))).await;
    }

    /// まだ開いていれば `true`。期限も延びる。
    async fn ping(&self, service: &str) -> anyhow::Result<bool> {
        let open: bool = self.0.ctx.call(service, PING, &self.0.id).await?;
        if open {
            self.0.state.lock().unwrap().open.insert(service.to_string(), Instant::now());
        }
        Ok(open)
    }
}

fn gone(service: &str) -> anyhow::Error {
    anyhow!("{service} のトランザクションは期限切れで取り消されました。中で時間のかかる処理をしないでください")
}

impl Inner {
    fn close(&self, service: &str) {
        self.state.lock().unwrap().open.remove(service);
    }

    async fn cancel(&self) {
        let open: Vec<String> = self.state.lock().unwrap().open.drain().map(|(s, _)| s).collect();
        join_all(open.iter().map(|s| cancel(&self.ctx, s, &self.id))).await;
    }
}

async fn cancel(ctx: &Ctx, service: &str, id: &str) {
    // 届かなくても、期限が来れば相手が取り消す
    let _ = ctx.call_timeout::<()>(service, CANCEL, &id, Duration::from_secs(2)).await;
}

/// 途中でやめたとき(タスクの中断など)に、相手を待たせない。
impl Drop for Inner {
    fn drop(&mut self) {
        let open: Vec<String> = self.state.get_mut().unwrap().open.drain().map(|(s, _)| s).collect();
        if let Ok(runtime) = tokio::runtime::Handle::try_current()
            && !open.is_empty()
        {
            let (ctx, id) = (self.ctx.clone(), std::mem::take(&mut self.id));
            runtime.spawn(async move { join_all(open.iter().map(|s| cancel(&ctx, s, &id))).await });
        }
    }
}

fn new_id() -> String {
    let random = || std::hash::RandomState::new().hash_one(Instant::now());
    let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |t| t.as_secs());
    format!("{at:x}-{:016x}{:016x}", random(), random())
}

impl Ctx {
    /// 複数の依頼を、全部反映されるか、全部取り消されるかのどちらかにする。`Err` を返すと取り消す。
    ///
    /// 失敗の型は、起こり得る理由を並べた enum([`macro@crate::TxError`])にすると、`match` で漏れなく分けられる。
    /// 断る理由が1種類なら `Answer<T, Refusal>`、分けないなら `anyhow::Result<T>` で受ける。
    ///
    /// 他の書き込みとぶつかると最初からやり直すので、中で送信などをしない。
    /// 複数のサービスを指定すると、終わるまでそのサービスへの他の書き込みが待つので、短く済ませる。
    /// 依頼が5秒途切れると、相手が取り消す。
    ///
    /// ```ignore
    /// ctx.transaction(Service::Bank, async |bank| {
    ///     let account = bank.request(&GetAccount { id: a }).await?;
    ///     bank.request(&Withdraw { id: a, amount: account.balance / 2 }).await?;
    ///     anyhow::Ok(())
    /// }).await?;
    ///
    /// let result: Result<(), BuyError> = ctx.transaction([Service::Bank, Service::Shop], async |tx| {
    ///     tx.request(&Withdraw { id, amount: 100 }).await?;
    ///     tx.request(&GiveItem { id, item }).await?;
    ///     Ok(())
    /// }).await;
    /// ```
    pub async fn transaction<T, E, Fut>(
        &self,
        services: impl Participants + Send,
        f: impl Fn(Transaction) -> Fut + Send + Sync,
    ) -> Result<T, E>
    where
        T: Send,
        E: TxError,
        Fut: Future<Output = Result<T, E>> + Send,
    {
        let mut names = services.names();
        names.sort();
        names.dedup();
        if names.is_empty() {
            return Err(anyhow!("使うサービスを指定してください").into());
        }
        let mut attempt = 0;
        loop {
            match self.try_transaction(&names, &f).await {
                Ok(value) => return Ok(value),
                Err(Stop::Failed(e)) => return Err(e),
                Err(Stop::Retry(why)) if attempt >= RETRIES => {
                    return Err(anyhow!("トランザクションを続けられません: {why}").into());
                }
                Err(Stop::Retry(_)) => {
                    attempt += 1;
                    // 同時に失敗した相手とずれるように、範囲を広げながらランダムに待つ
                    let range = 8_000_u64 << attempt.min(6);
                    let random = std::hash::RandomState::new().hash_one(attempt);
                    tokio::time::sleep(Duration::from_micros(random % range)).await;
                }
            }
        }
    }

    async fn try_transaction<T, E, Fut>(
        &self,
        names: &[String],
        f: &(impl Fn(Transaction) -> Fut + Send + Sync),
    ) -> Result<T, Stop<E>>
    where
        T: Send,
        E: TxError,
        Fut: Future<Output = Result<T, E>> + Send,
    {
        let tx = Transaction(Arc::new(Inner {
            ctx: self.clone(),
            id: new_id(),
            services: names.to_vec(),
            turn: tokio::sync::Mutex::new(()),
            state: Mutex::default(),
        }));
        let begin = Begin { id: tx.0.id.clone(), exclusive: names.len() > 1 };
        for service in names {
            // 返事が届かなくても、開いているかもしれない
            tx.0.state.lock().unwrap().open.insert(service.clone(), Instant::now());
            match self.call::<Begun>(service, BEGIN, &begin).await {
                Ok(Begun::Ready) => {}
                Ok(Begun::Busy) => {
                    tx.0.cancel().await;
                    return Err(Stop::Retry("他のトランザクションが終わりません"));
                }
                Err(e) => {
                    tx.0.cancel().await;
                    let e = anyhow::Error::new(e).context(format!("{service} でトランザクションを始められません"));
                    return Err(Stop::Failed(e.into()));
                }
            }
        }

        let result = f(tx.clone()).await;
        let dead = tx.0.state.lock().unwrap().dead;
        let value = match (result, dead) {
            (_, Some(Dead::Retry)) => {
                tx.0.cancel().await;
                return Err(Stop::Retry("他の書き込みとぶつかり続けています"));
            }
            (Err(e), _) => {
                tx.0.cancel().await;
                return Err(Stop::Failed(e));
            }
            (Ok(_), Some(Dead::Failed)) => {
                tx.0.cancel().await;
                return Err(Stop::Failed(anyhow!("失敗した依頼があるので、全部取り消しました").into()));
            }
            (Ok(value), None) => value,
        };
        match tx.commit().await {
            Ok(()) => Ok(value),
            Err(Stop::Retry(why)) => Err(Stop::Retry(why)),
            Err(Stop::Failed(e)) => Err(Stop::Failed(e.into())),
        }
    }
}

impl Transaction {
    async fn commit(&self) -> Result<(), Stop<anyhow::Error>> {
        let inner = &self.0;
        let _turn = inner.turn.lock().await;
        let steps = std::mem::take(&mut inner.state.lock().unwrap().steps);
        // 使わなかったサービスは、先に放す
        for service in inner.services.iter().filter(|s| !steps.contains_key(*s)) {
            inner.close(service);
            cancel(&inner.ctx, service, &inner.id).await;
        }
        let parts: Vec<Part> =
            steps.into_iter().map(|(service, steps)| Part { service, steps }).collect();
        let Some(first) = parts.first().map(|p| p.service.clone()) else { return Ok(()) };

        let several = parts.len() > 1;
        if several {
            // 確定し始める前に、全員がまだ開いていることを確かめる
            for (part, open) in parts.iter().zip(join_all(parts.iter().map(|p| self.ping(&p.service))).await) {
                if !matches!(open, Ok(true)) {
                    inner.cancel().await;
                    return Err(Stop::Failed(open.err().unwrap_or_else(|| gone(&part.service))));
                }
            }
        }
        let id = inner.id.clone();
        let plan = several.then(|| Plan { id: id.clone(), from: inner.ctx.name().to_string(), parts });
        let reply =
            inner.ctx.call_timeout::<Committed>(&first, COMMIT, &Commit { id, plan }, COMMIT_TIMEOUT).await;
        let outcome = match reply {
            Ok(Committed::Unknown(_)) | Err(_) => self.ask(&first, several).await,
            Ok(outcome) => outcome,
        };
        // 確定したなら、残りは最初のサービスが進める。こちらから取り消してはいけない
        if matches!(outcome, Committed::Conflict | Committed::Gone) {
            inner.close(&first);
            inner.cancel().await;
        } else {
            inner.state.lock().unwrap().open.clear();
        }
        match outcome {
            Committed::Done => Ok(()),
            Committed::Pending(rest) => {
                tracing::warn!(
                    "トランザクション {} は確定しましたが、{} がまだ終わっていません。続きは {first} が進めます",
                    inner.id,
                    rest.join("、")
                );
                Ok(())
            }
            Committed::Conflict => Err(Stop::Retry("他の書き込みとぶつかり続けています")),
            Committed::Gone => Err(Stop::Failed(gone(&first))),
            Committed::Unknown(why) => Err(Stop::Failed(anyhow!(
                "トランザクション {} が確定したか分かりません({why})。やり直す前に、結果を確かめてください",
                inner.id
            ))),
        }
    }

    /// 確定の返事が届かなかったときに、結果を聞き直す。
    async fn ask(&self, service: &str, several: bool) -> Committed {
        let mut last = "返事がありません".to_string();
        for _ in 0..15 {
            match self.0.ctx.call_timeout(service, STATUS, &self.0.id, Duration::from_secs(2)).await {
                Ok(Status::Done) => return Committed::Done,
                // 内容を保存する形なら、残っていないことが、確定していない証拠になる
                Ok(Status::Unknown) if several => return Committed::Gone,
                Ok(Status::Unknown) => return Committed::Unknown(format!("{service} が再起動しました")),
                Ok(Status::Open) => last = format!("{service} が確定の途中です"),
                Err(e) => last = e.to_string(),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Committed::Unknown(last)
    }
}

/// `nekobus-db` が使うもの。
#[doc(hidden)]
pub fn encode(value: &impl serde::Serialize) -> anyhow::Result<Vec<u8>> {
    codec::to_vec(value).context("送る形に変換できません")
}
#[doc(hidden)]
pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<T> {
    codec::from_slice(bytes).context("届いた内容を読めません")
}
