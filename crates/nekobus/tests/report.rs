//! 知らせはプロセスで最初のサービスのものになるので、1つのテストにまとめる。

use std::time::Duration;

use nekobus::{CallError, LocalBus, Report, SERVICE_REPORT, Service, Severity};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test(flavor = "multi_thread")]
async fn problems_reach_the_receiver() {
    let bus = LocalBus::new();
    let (tx, mut rx) = mpsc::unbounded_channel::<Report>();
    let mut worker = Service::on_bus(&bus, "worker");
    worker.handle("panic", |_, (): ()| async move {
        if true {
            panic!("ぱにっく");
        }
        Ok(())
    });
    worker.handle("fail", |_, (): ()| async move {
        Err::<(), _>(anyhow::anyhow!("原因").context("外側"))
    });
    let ctx = worker.ctx();

    let mut admin = Service::on_bus(&bus, "admin");
    admin.on_durable_event(SERVICE_REPORT, move |_, report: Report| {
        let tx = tx.clone();
        async move { Ok(tx.send(report)?) }
    });
    let run = tokio::spawn(worker.run_with(async |service| {
        tracing::warn!(n = 1, "準備中");
        tracing::info!("これは送らない");
        service.spawn(|_| async move {
            tokio::time::sleep(Duration::from_millis(600)).await;
            anyhow::bail!("もうだめ")
        });
        Ok(())
    }));
    tokio::spawn(admin.run());

    let mut next = async || {
        let report = timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();
        assert_eq!(report.service, "worker");
        (report.severity, report.text)
    };
    let (severity, text) = next().await;
    assert_eq!((severity, text.as_str()), (Severity::Warning, "準備中 n=1\n(report)"));

    ctx.notify("お知らせ").await.unwrap();
    assert_eq!(next().await, (Severity::Info, "お知らせ".into()));
    assert!(ctx.call::<()>("worker", "panic", &()).await.is_err());
    let (severity, text) = next().await;
    assert!(severity == Severity::Error && text.contains("ぱにっく"), "{text}");

    // ハンドラの Err は、呼んだ側に返すほか、受けた側からも届く
    let e = ctx.call::<()>("worker", "fail", &()).await.unwrap_err();
    assert_eq!(e, CallError::Internal("worker.fail: 外側: 原因".into()));
    let (severity, text) = next().await;
    assert!(severity == Severity::Error && text.starts_with("[worker.fail] 外側: 原因"), "{text}");

    // 終わる前に、理由が届く
    assert_eq!(run.await.unwrap().unwrap_err().to_string(), "もうだめ");
    let (severity, text) = next().await;
    assert!(severity == Severity::Error && text.starts_with("終了します: もうだめ"), "{text}");
}
