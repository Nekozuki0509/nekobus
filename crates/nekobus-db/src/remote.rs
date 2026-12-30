//! 依頼する側が持つトランザクション(`Ctx::transaction`)を受ける。
//!
//! 1つのトランザクションに1つのタスクを割り当て、依頼が5秒途切れたら取り消す。
//!
//! 複数のサービスにまたがるときは、変更と同じトランザクションで [`LOG`] に1行書く。その行があることが、確定した証拠になる。
//! 最初に確定したサービスは全体の内容も持つので、残りが終わるまで何度でも続きを頼む。頼まれた側は、
//! 開いていれば確定し、もう開いていなければ(落ちた、期限が切れた)内容どおりにやり直す。

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context as _, Result, anyhow};
use futures::{FutureExt, future::BoxFuture};
use nekobus::{Ctx, Rpc, Service, TxError, tx::wire::*};
use surrealdb::types::{Bytes, Object, RecordId, Value};
use tokio::{
    sync::{RwLockReadGuard, RwLockWriteGuard, mpsc, oneshot},
    time::timeout,
};

use crate::{
    Database, Tx,
    column::{field, object},
    database::is_conflict,
};

const LOG: &str = "nekobus_tx";
/// 依頼が途切れてから取り消すまで。
const IDLE: Duration = Duration::from_secs(5);
/// 開くときに、先に開いているものを待つ時間。先に開けた別のサービスの [`IDLE`] より短くする。
const WAIT: Duration = Duration::from_secs(3);
/// 残りのサービスを、その場で待つ時間。過ぎたら [`recover`] が続ける。
const DRIVE: Duration = Duration::from_secs(5);
const RECOVER: Duration = Duration::from_secs(5);
/// 確定したことを覚えておく時間(返事が届かなかったときに答えるため)。
const REMEMBER: Duration = Duration::from_secs(600);

/// 返事と、断ったか
type Answer = (Vec<u8>, bool);
type Handler = Arc<dyn Fn(Tx, Vec<u8>) -> BoxFuture<'static, Result<Answer>> + Send + Sync>;

pub(crate) struct Remote {
    installed: AtomicBool,
    ops: Mutex<Vec<(String, Handler)>>,
    sessions: Mutex<Option<HashMap<String, mpsc::Sender<Ask>>>>,
    done: Mutex<Option<HashMap<String, Instant>>>,
    log: tokio::sync::OnceCell<()>,
}

impl Remote {
    pub const fn new() -> Self {
        Self {
            installed: AtomicBool::new(false),
            ops: Mutex::new(Vec::new()),
            sessions: Mutex::new(None),
            done: Mutex::new(None),
            log: tokio::sync::OnceCell::const_new(),
        }
    }

    fn session(&self, id: &str) -> Option<mpsc::Sender<Ask>> {
        self.sessions.lock().unwrap().as_ref()?.get(id).cloned()
    }

    fn handler(&self, op: &str) -> Option<Handler> {
        self.ops.lock().unwrap().iter().find(|(name, _)| name == op).map(|(_, h)| h.clone())
    }
}

/// [`ServeTx::serve_tx`] に渡せる処理: `async fn(&Tx, R) -> Result<T, E>` か、`Fn(Tx, R)` のクロージャ。
///
/// `M` は、どちらの形かを見分けるための印で、書く必要はない。
#[diagnostic::on_unimplemented(
    message = "`serve_tx` に渡せる形ではありません",
    label = "`async fn(&Tx, 依頼の型) -> Answer<T, Refusal>` か `|tx: Tx, req: 依頼の型| async move {{ .. }}` を渡してください",
    note = "クロージャは `&Tx` では受けられません。`tx: Tx` で受けてください",
    note = "クロージャの最後の `.into()` は要りません(`serve_tx` が変換します)"
)]
pub trait TxHandler<R, M>: Send + Sync + 'static {
    /// うまくいったときに返す型。
    type Value: Send;
    /// 失敗の型。
    type Fail;

    #[doc(hidden)]
    fn run(&self, tx: Tx, req: R) -> BoxFuture<'_, Result<Self::Value, Self::Fail>>;
}

#[doc(hidden)]
pub struct ByValue;
#[doc(hidden)]
pub struct ByRef;

impl<R, F, Fut, T, E> TxHandler<R, ByValue> for F
where
    F: Fn(Tx, R) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send,
{
    type Value = T;
    type Fail = E;

    fn run(&self, tx: Tx, req: R) -> BoxFuture<'_, Result<T, E>> {
        self(tx, req).boxed()
    }
}

/// `&Tx` を借りたままの処理を表す。`Fn(&Tx, R) -> Fut` とは書けない(`Fut` が借用ごとに違う型になる)ため。
#[doc(hidden)]
pub trait Borrowing<'a, R>: Fn(&'a Tx, R) -> Self::Fut {
    type Fut: Future<Output = Self::Out> + Send + 'a;
    type Out;
}
impl<'a, R, F, Fut> Borrowing<'a, R> for F
where
    F: Fn(&'a Tx, R) -> Fut,
    Fut: Future + Send + 'a,
{
    type Fut = Fut;
    type Out = Fut::Output;
}

impl<R, F, T, E> TxHandler<R, ByRef> for F
where
    F: for<'a> Borrowing<'a, R, Out = Result<T, E>> + Send + Sync + 'static,
    R: Send + 'static,
    T: Send,
{
    type Value = T;
    type Fail = E;

    fn run(&self, tx: Tx, req: R) -> BoxFuture<'_, Result<T, E>> {
        async move { self(&tx, req).await }.boxed()
    }
}

/// トランザクションの中で動く処理を登録する。
pub trait ServeTx {
    /// [`Rpc`] を、トランザクションの中で受ける。`Err` を返すと、断るときも内部エラーのときも、全部取り消す。
    ///
    /// 単独の依頼(`ctx.request`)にも、依頼する側が持つトランザクション(`ctx.transaction`)にも使われる。
    /// ぶつかるとやり直すので、中では DB の操作だけを行う。
    ///
    /// 返した型は、`#[rpc(..)]` に書いた型へ `From` で変換して届ける。DB の型のまま返せる。
    ///
    /// ```ignore
    /// service.serve_tx(&DB, withdraw);
    ///
    /// async fn withdraw(tx: &Tx, req: Withdraw) -> Answer<Account, Refusal> {
    ///     let accounts = ACCOUNTS.on(tx);
    ///     let mut account = accounts.get(&req.id).await?.ok_or_else(|| Refusal::not_found(&req.id))?;
    ///     // ..
    ///     Ok(accounts.put(account).await?)
    /// }
    /// ```
    ///
    /// その場に書くなら `|tx: Tx, req: Withdraw| async move { .. }`。クロージャは `&Tx` では受けられない。
    ///
    /// # Panics
    /// 別のサービス宛ての型を渡した場合。
    fn serve_tx<R, M, F>(&mut self, db: &'static Database, f: F) -> &mut Self
    where
        R: Rpc,
        F: TxHandler<R, M, Fail = R::Fail>,
        F::Value: Into<R::Value>;
}

impl ServeTx for Service {
    fn serve_tx<R, M, F>(&mut self, db: &'static Database, f: F) -> &mut Self
    where
        R: Rpc,
        F: TxHandler<R, M, Fail = R::Fail>,
        F::Value: Into<R::Value>,
    {
        self.assert_mine(R::SERVICE, R::OP);
        let f = Arc::new(f);
        let in_session = f.clone();
        let handler: Handler = Arc::new(move |tx, payload| {
            let f = in_session.clone();
            async move {
                let result = f.run(tx, nekobus::tx::decode(&payload)?).await;
                let refused = result.is_err();
                Ok((nekobus::tx::encode(&R::settle(result.map(Into::into))?)?, refused))
            }
            .boxed()
        });
        db.remote.ops.lock().unwrap().push((R::OP.to_string(), handler));
        self.handle(R::OP, move |_, req: R| {
            let f = f.clone();
            async move {
                // やり直すたびに、新しい依頼として渡す
                let payload = nekobus::tx::encode(&req)?;
                let (f, payload) = (&f, &payload);
                let run = |tx| async move { f.run(tx, nekobus::tx::decode(payload)?).await };
                let result = db.attempt(run, check, |e| Err(e.into())).await;
                R::settle(result.map(Into::into))
            }
        });
        if !db.remote.installed.swap(true, Ordering::Relaxed) {
            install(self, db);
        }
        self
    }
}

/// 失敗なら `Err`。内部の問題なら、その中身も入る。
fn check<T, E: TxError>(result: &Result<T, E>) -> Result<(), Option<&anyhow::Error>> {
    result.as_ref().map(|_| ()).map_err(E::internal)
}

fn install(service: &mut Service, db: &'static Database) {
    service.handle(BEGIN, move |ctx, begin: Begin| open(db, ctx, begin));
    service.handle(RUN, move |_, run: Run| async move {
        Ok(ask(db, &run.id, |reply| Ask::Run(run.step, reply)).await.unwrap_or(Ran::Gone))
    });
    service.handle(PING, move |_, id: String| async move { Ok(ask(db, &id, Ask::Ping).await.is_some()) });
    service.handle(CANCEL, move |_, id: String| async move {
        ask(db, &id, Ask::Cancel).await;
        Ok(())
    });
    service.handle(COMMIT, move |ctx, Commit { id, plan }: Commit| async move {
        let mark = plan.clone().map(|plan| Mark { plan, first: true });
        let outcome = ask(db, &id, |reply| Ask::Commit(mark, reply)).await.unwrap_or(Committed::Gone);
        let (Committed::Done, Some(plan)) = (&outcome, plan) else { return Ok(outcome) };
        fault("after_first_commit");
        let rest = drive(db, &ctx, &plan, DRIVE).await?;
        Ok(if rest.is_empty() { Committed::Done } else { Committed::Pending(rest) })
    });
    service.handle(STATUS, move |_, id: String| async move {
        // 閉じる前に結果を記録するので、この順番なら見落とさない
        let open = db.remote.session(&id).is_some();
        let known = db.remote.done.lock().unwrap().as_ref().is_some_and(|d| d.contains_key(&id));
        Ok(match (known || marked(db, &id).await?, open) {
            (true, _) => Status::Done,
            (false, true) => Status::Open,
            (false, false) => Status::Unknown,
        })
    });
    service.handle(FINISH, move |ctx, plan: Plan| async move { finish(db, ctx.name(), plan).await });
    service.spawn(move |ctx| recover(db, ctx));
}

/// 確定の途中で落ちたときの動きを確かめるためのもの(開発用のビルドだけ)。
fn fault(point: &str) {
    if cfg!(debug_assertions) && std::env::var("NEKOBUS_DB_FAULT").is_ok_and(|p| p == point) {
        eprintln!("fault: {point}");
        std::process::abort();
    }
}

// ───────────── 1つのトランザクション ─────────────

enum Ask {
    Run(Step, oneshot::Sender<Ran>),
    Ping(oneshot::Sender<()>),
    Commit(Option<Mark>, oneshot::Sender<Committed>),
    Cancel(oneshot::Sender<()>),
}

/// 確定と一緒に書く記録。
struct Mark {
    plan: Plan,
    /// 最初に確定するサービスか(残りを進める役)
    first: bool,
}

/// 持っている間、他の書き込みを待たせるか、他が待たせるのを防ぐ。
#[allow(dead_code)]
enum Gate {
    Shared(RwLockReadGuard<'static, ()>),
    Exclusive(RwLockWriteGuard<'static, ()>),
}

async fn ask<T>(db: &Database, id: &str, make: impl FnOnce(oneshot::Sender<T>) -> Ask) -> Option<T> {
    let (tx, rx) = oneshot::channel();
    db.remote.session(id)?.send(make(tx)).await.ok()?;
    rx.await.ok()
}

async fn open(db: &'static Database, ctx: Ctx, Begin { id, exclusive }: Begin) -> Result<Begun> {
    let gate = if exclusive {
        timeout(WAIT, db.gate.write()).await.map(Gate::Exclusive)
    } else {
        timeout(WAIT, db.gate.read()).await.map(Gate::Shared)
    };
    let Ok(gate) = gate else { return Ok(Begun::Busy) };
    let tx = Tx::begin(db).await?;
    let (sender, receiver) = mpsc::channel(8);
    db.remote.sessions.lock().unwrap().get_or_insert_default().insert(id.clone(), sender);
    tokio::spawn(async move {
        session(db, ctx.name(), &id, tx, receiver).await;
        db.remote.sessions.lock().unwrap().get_or_insert_default().remove(&id);
        drop(gate);
    });
    Ok(Begun::Ready)
}

async fn session(db: &'static Database, me: &str, id: &str, tx: Tx, mut asks: mpsc::Receiver<Ask>) {
    loop {
        match timeout(IDLE, asks.recv()).await {
            Ok(Some(Ask::Ping(reply))) => _ = reply.send(()),
            Ok(Some(Ask::Run(step, reply))) => {
                let ran = run(db, me, &tx, &step).await;
                if !matches!(ran, Ran::Done(_)) {
                    // 1つでも失敗したら、全部取り消す
                    tx.cancel().await;
                    let _ = reply.send(ran);
                    return;
                }
                let _ = reply.send(ran);
            }
            Ok(Some(Ask::Commit(mark, reply))) => {
                let outcome = commit(db, id, tx, mark).await;
                if outcome == Committed::Done {
                    let mut done = db.remote.done.lock().unwrap();
                    done.get_or_insert_default().insert(id.to_string(), Instant::now());
                }
                let _ = reply.send(outcome);
                return;
            }
            Ok(Some(Ask::Cancel(reply))) => {
                tx.cancel().await;
                let _ = reply.send(());
                return;
            }
            Ok(None) | Err(_) => {
                tx.cancel().await;
                tracing::warn!("[{me}] 依頼が途切れたので、トランザクション {id} を取り消しました");
                return;
            }
        }
    }
}

async fn run(db: &Database, me: &str, tx: &Tx, step: &Step) -> Ran {
    let label = format!("{me}.{}", step.op);
    let Some(handler) = db.remote.handler(&step.op) else {
        return Ran::Failed("トランザクションの中では使えません(serve_tx で登録した操作だけ)".into());
    };
    match handler(tx.clone(), step.payload.clone()).await {
        Ok((bytes, false)) => Ran::Done(bytes),
        Ok((bytes, true)) => Ran::Refused(bytes),
        Err(e) if is_conflict(&e) => Ran::Conflict,
        Err(e) => {
            tracing::error!("[{label}] {e:#}");
            Ran::Failed(format!("{e:#}"))
        }
    }
}

async fn commit(db: &Database, id: &str, tx: Tx, mark: Option<Mark>) -> Committed {
    let marks = mark.is_some();
    let result = async {
        if let Some(mark) = mark {
            write_mark(db, &tx, &mark).await?;
        }
        tx.commit().await
    };
    match result.await {
        Ok(()) => Committed::Done,
        Err(e) if is_conflict(&e) => Committed::Conflict,
        // 接続が切れた場合などは、確定したかを記録で確かめる
        Err(_) if marks && marked(db, id).await.unwrap_or(false) => Committed::Done,
        Err(e) => {
            tracing::error!("トランザクション {id} を確定できません: {e:#}");
            Committed::Unknown(format!("{e:#}"))
        }
    }
}

// ───────────── 記録 ─────────────

fn record(id: &str) -> Value {
    Value::RecordId(RecordId::new(LOG, id))
}

async fn define_log(db: &Database) -> Result<()> {
    let define = async || {
        let sql = format!("DEFINE TABLE IF NOT EXISTS {LOG} TYPE NORMAL SCHEMALESS");
        db.client()?.query(sql).await?.check()?;
        anyhow::Ok(())
    };
    db.remote.log.get_or_try_init(define).await.map(|_| ())
}

async fn marked(db: &Database, id: &str) -> Result<bool> {
    define_log(db).await?;
    let mut found = db.client()?.query("SELECT VALUE id FROM $id").bind(("id", record(id))).await?.check()?;
    Ok(matches!(found.take::<Value>(0)?, Value::Array(rows) if !rows.is_empty()))
}

async fn write_mark(db: &Database, tx: &Tx, mark: &Mark) -> Result<()> {
    define_log(db).await?;
    let mut row = Object::new();
    row.insert("plan", Value::Bytes(Bytes::from(nekobus::tx::encode(&mark.plan)?)));
    row.insert("pending", Value::Bool(mark.first));
    tx.query("CREATE $id CONTENT $row; UPDATE $id SET at = time::now()")
        .bind(("id", record(&mark.plan.id)))
        .bind(("row", Value::Object(row)))
        .await?
        .check()?;
    Ok(())
}

async fn settle(db: &Database, id: &str) -> Result<()> {
    db.client()?.query("UPDATE $id SET pending = false").bind(("id", record(id))).await?.check()?;
    Ok(())
}

// ───────────── 複数のサービス ─────────────

/// 残りのサービスを確定させ、`limit` までに終わらなかったものを返す。
async fn drive(db: &Database, ctx: &Ctx, plan: &Plan, limit: Duration) -> Result<Vec<String>> {
    let until = Instant::now() + limit;
    let mut rest: Vec<&Part> = plan.parts.iter().filter(|p| p.service != ctx.name()).collect();
    loop {
        let mut left = Vec::new();
        // 依頼した側が待っている間は、早めに切り上げて recover に任せる
        let wait = if limit.is_zero() { Duration::from_secs(15) } else { limit };
        for part in rest {
            match ctx.call_timeout(&part.service, FINISH, plan, wait).await {
                Ok(Finished::Done) => {}
                Ok(Finished::Refused(why)) => tracing::error!(
                    "トランザクション {} は、{} では反映済みですが、{} では断られました。手で直してください\n理由: {why}\n{}",
                    plan.id,
                    ctx.name(),
                    part.service,
                    describe(plan)
                ),
                Ok(Finished::Retry(e)) => {
                    tracing::info!("トランザクション {} の続きを待ちます({}): {e}", plan.id, part.service);
                    left.push(part);
                }
                Err(e) => {
                    tracing::info!("トランザクション {} の続きを待ちます({}): {e}", plan.id, part.service);
                    left.push(part);
                }
            }
        }
        if left.is_empty() {
            settle(db, &plan.id).await?;
            return Ok(Vec::new());
        }
        if Instant::now() >= until {
            return Ok(left.iter().map(|p| p.service.clone()).collect());
        }
        rest = left;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// 管理者が読むための、全体の内容。
fn describe(plan: &Plan) -> String {
    let mut lines = vec![format!("依頼: {}", plan.from)];
    for part in &plan.parts {
        for step in &part.steps {
            let payload = nekobus::tx::decode::<serde_json::Value>(&step.payload);
            let payload = payload.map_or_else(|_| "(読めません)".into(), |v| v.to_string());
            lines.push(format!("{}.{} {payload}", part.service, step.op));
        }
    }
    lines.join("\n")
}

/// 最初のサービスが確定した後に、自分の分を確定する。何度頼まれても1回だけ反映する。
async fn finish(db: &'static Database, me: &str, plan: Plan) -> Result<Finished> {
    fault("before_finish");
    let mark = Mark { plan: plan.clone(), first: false };
    if ask(db, &plan.id, |reply| Ask::Commit(Some(mark), reply)).await == Some(Committed::Done) {
        return Ok(Finished::Done);
    }
    // もう開いていないので、内容どおりにやり直す
    let Ok(_gate) = timeout(Duration::from_secs(8), db.gate.write()).await else {
        return Ok(Finished::Retry("他のトランザクションが終わりません".into()));
    };
    if marked(db, &plan.id).await? {
        return Ok(Finished::Done);
    }
    let tx = Tx::begin(db).await?;
    let steps = plan.parts.iter().filter(|p| p.service == me).flat_map(|p| &p.steps);
    for step in steps {
        let outcome = match run(db, me, &tx, step).await {
            Ran::Done(_) => continue,
            Ran::Refused(bytes) => {
                let why = nekobus::tx::decode::<serde_json::Value>(&bytes);
                Finished::Refused(format!("{}: {}", step.op, why.map_or_else(|e| e.to_string(), |v| v.to_string())))
            }
            Ran::Failed(e) => Finished::Retry(e),
            Ran::Conflict | Ran::Gone => Finished::Retry("ぶつかりました".into()),
        };
        tx.cancel().await;
        return Ok(outcome);
    }
    let id = plan.id.clone();
    Ok(match commit(db, &id, tx, Some(Mark { plan, first: false })).await {
        Committed::Done => {
            tracing::info!("[{me}] 途切れていたトランザクション {id} を反映しました");
            Finished::Done
        }
        other => Finished::Retry(format!("{other:?}")),
    })
}

/// 終わっていないものの続きを進める。起動したときと、一定時間ごと。
async fn recover(db: &'static Database, ctx: Ctx) -> Result<()> {
    loop {
        if let Err(e) = recover_once(db, &ctx).await {
            tracing::warn!("途切れたトランザクションを確認できません: {e:#}");
        }
        if let Some(done) = db.remote.done.lock().unwrap().as_mut() {
            done.retain(|_, at| at.elapsed() < REMEMBER);
        }
        tokio::time::sleep(RECOVER).await;
    }
}

async fn recover_once(db: &'static Database, ctx: &Ctx) -> Result<()> {
    define_log(db).await?;
    // 記録は、遅れて届いた依頼を二重に反映しないために、しばらく残す
    let sql = format!(
        "DELETE {LOG} WHERE pending = false AND at < time::now() - 30d; SELECT plan FROM {LOG} WHERE pending = true"
    );
    let rows: Value = db.client()?.query(sql).await?.check()?.take(1)?;
    let Value::Array(rows) = rows else { return Err(anyhow!("記録を読めません")) };
    for row in rows.into_vec() {
        let plan: Bytes = field(&mut object(row)?, "plan")?;
        let plan: Plan = nekobus::tx::decode(&plan.into_inner()).context("記録が壊れています")?;
        drive(db, ctx, &plan, Duration::ZERO).await?;
    }
    Ok(())
}
