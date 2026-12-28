//! 警告とエラーを stderr に出し、同じものを管理者向けの知らせとしても送る。
//!
//! `tracing::warn!` と `tracing::error!`、パニックが対象。[`SERVICE_REPORT`] の永続イベントとして流すので、
//! 受け取る側が止まっていても起動後に届く。

use std::{
    collections::HashMap,
    fmt::Write as _,
    io::IsTerminal as _,
    sync::OnceLock,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{EnvFilter, Layer, layer::Context, layer::SubscriberExt, util::SubscriberInitExt};

use crate::Ctx;

/// 警告、エラー、[`Ctx::notify`] で流れる永続イベント。中身は [`Report`]。
pub const SERVICE_REPORT: &str = "service.report";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Severity {
    Info,
    Warning,
    Error,
}

/// 管理者に伝えること。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub service: String,
    pub severity: Severity,
    pub text: String,
    /// 起きた時刻(UNIX 秒)
    pub at: u64,
    /// まとめて省いた、同じ内容の件数
    pub repeated: u32,
}

/// 同じ内容は、この間は1回だけ送る。
const SAME: Duration = Duration::from_secs(600);
/// `WINDOW` の間に送る数。
const LIMIT: u32 = 10;
const WINDOW: Duration = Duration::from_secs(60);
/// 知らせを運ぶクレート。これを知らせると、送るたびに次の知らせが生まれかねない。
const CARRIERS: [&str; 5] = ["async_nats", "twilight", "hyper", "rustls", "reqwest"];

enum Item {
    Report(Severity, String),
    Flush(oneshot::Sender<()>),
}

static QUEUE: OnceLock<mpsc::UnboundedSender<Item>> = OnceLock::new();

/// 最初に呼んだサービスの知らせとして送る。2回目からは何もしない。
pub(crate) fn install(ctx: &Ctx) {
    let mut queue = None;
    QUEUE.get_or_init(|| {
        let (tx, rx) = mpsc::unbounded_channel();
        queue = Some(rx);
        tx
    });
    let Some(queue) = queue else { return };
    tokio::spawn(send_all(ctx.clone(), queue));

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,surrealdb=warn,surrealdb_core=warn,async_nats=warn"));
    let stderr = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .with_filter(filter);
    if tracing_subscriber::registry().with(Reporter).with(stderr).try_init().is_err() {
        eprintln!("tracing の設定が済んでいるので、警告とエラーは管理者に届きません");
    }

    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        previous(info);
        push(Severity::Error, info.to_string());
    }));
}

fn push(severity: Severity, text: String) {
    if let Some(queue) = QUEUE.get() {
        let _ = queue.send(Item::Report(severity, text));
    }
}

/// 溜まっている分を送り終えるまで待つ(終了する前に使う)。
pub(crate) async fn flush() {
    let Some(queue) = QUEUE.get() else { return };
    let (tx, rx) = oneshot::channel();
    if queue.send(Item::Flush(tx)).is_ok() {
        let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
    }
}

struct Reporter;

impl<S: Subscriber> Layer<S> for Reporter {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let meta = event.metadata();
        let severity = match *meta.level() {
            Level::ERROR => Severity::Error,
            Level::WARN => Severity::Warning,
            _ => return,
        };
        if CARRIERS.iter().any(|c| meta.target().starts_with(c)) {
            return;
        }
        let mut text = Text::default();
        event.record(&mut text);
        push(severity, format!("{}{}\n({})", text.message, text.fields, meta.target()));
    }
}

#[derive(Default)]
struct Text {
    message: String,
    fields: String,
}
impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let _ = match field.name() {
            "message" => write!(self.message, "{value:?}"),
            name => write!(self.fields, " {name}={value:?}"),
        };
    }
}

/// 送る量の調整。
struct Throttle {
    /// 内容 → (最後に送った時刻, その後に省いた数)
    recent: HashMap<(Severity, String), (Instant, u32)>,
    window: Instant,
    sent: u32,
    dropped: u32,
}

impl Throttle {
    fn new(now: Instant) -> Self {
        Self { recent: HashMap::new(), window: now, sent: 0, dropped: 0 }
    }

    /// 送ってよければ、その前に省いた同じ内容の数を返す。
    fn admit(&mut self, severity: Severity, text: &str, now: Instant) -> Option<u32> {
        let key = (severity, text.to_string());
        if let Some((at, skipped)) = self.recent.get_mut(&key)
            && now - *at < SAME
        {
            *skipped += 1;
            return None;
        }
        if now - self.window >= WINDOW {
            (self.window, self.sent) = (now, 0);
        }
        if self.sent >= LIMIT {
            self.dropped += 1;
            return None;
        }
        self.sent += 1;
        Some(self.recent.insert(key, (now, 0)).map_or(0, |(_, skipped)| skipped))
    }

    /// 期限の過ぎた記録を片付け、まだ伝えていない省略を返す。
    fn expire(&mut self, now: Instant) -> Vec<(Severity, String, u32)> {
        let mut rest = Vec::new();
        self.recent.retain(|(severity, text), (at, skipped)| {
            let keep = now - *at < SAME;
            if !keep && *skipped > 0 {
                rest.push((*severity, text.clone(), *skipped));
            }
            keep
        });
        if self.dropped > 0 && now - self.window >= WINDOW {
            let text = format!("知らせが多すぎるため {} 件を省きました。ログを確認してください", self.dropped);
            rest.push((Severity::Warning, text, 0));
            self.dropped = 0;
        }
        rest
    }
}

async fn send_all(ctx: Ctx, mut queue: mpsc::UnboundedReceiver<Item>) {
    let mut throttle = Throttle::new(Instant::now());
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    loop {
        tokio::select! {
            item = queue.recv() => match item {
                Some(Item::Report(severity, text)) => {
                    if let Some(repeated) = throttle.admit(severity, &text, Instant::now()) {
                        send(&ctx, severity, text, repeated).await;
                    }
                }
                Some(Item::Flush(done)) => _ = done.send(()),
                None => return,
            },
            _ = tick.tick() => {
                for (severity, text, repeated) in throttle.expire(Instant::now()) {
                    send(&ctx, severity, text, repeated).await;
                }
            }
        }
    }
}

async fn send(ctx: &Ctx, severity: Severity, text: String, repeated: u32) {
    if let Err(e) = ctx.emit_durable(SERVICE_REPORT, &Report::new(ctx, severity, text, repeated)).await {
        // ここで warn! を使うと、また知らせになる
        eprintln!("管理者への知らせを送れません: {e}");
    }
}

impl Report {
    pub(crate) fn new(ctx: &Ctx, severity: Severity, text: String, repeated: u32) -> Self {
        let at = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |t| t.as_secs());
        Self { service: ctx.name().to_string(), severity, text, at, repeated }
    }
}

/// 届いたものの処理に失敗したときに使う。知らせ自体の失敗は、知らせにしない。
pub(crate) fn failed(label: &str, message: std::fmt::Arguments<'_>, severity: Severity) {
    if label.ends_with(SERVICE_REPORT) {
        eprintln!("[{label}] {message}");
    } else if severity == Severity::Error {
        tracing::error!("[{label}] {message}");
    } else {
        tracing::warn!("[{label}] {message}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn throttling() {
        let start = Instant::now();
        let mut t = Throttle::new(start);
        assert_eq!(t.admit(Severity::Error, "a", start), Some(0));
        assert_eq!(t.admit(Severity::Error, "a", start), None);
        assert_eq!(t.admit(Severity::Warning, "a", start), Some(0));
        for i in 0..20 {
            t.admit(Severity::Error, &i.to_string(), start);
        }
        assert_eq!(t.dropped, 12);
        assert!(t.expire(start).is_empty());
        let rest = t.expire(start + WINDOW);
        assert!(rest.len() == 1 && rest[0].1.contains("12 件"), "{rest:?}");
        // 同じ内容は、期限が過ぎたら数だけ伝える
        assert_eq!(t.expire(start + SAME), [(Severity::Error, "a".to_string(), 1)]);
        assert_eq!(t.admit(Severity::Error, "a", start + SAME), Some(0));
    }
}
