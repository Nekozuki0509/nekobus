//! 実際の nats-server を使う。`NEKOBUS_TEST_NATS=nats://127.0.0.1:4222` のときだけ動く。
#![cfg(feature = "nats")]

use std::time::Duration;

use nekobus::{CallError, Service};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test]
async fn roundtrip_over_nats() {
    let Ok(url) = std::env::var("NEKOBUS_TEST_NATS") else { return };
    let n = std::process::id();
    let (a_name, b_name) = (format!("a{n}"), format!("b{n}"));
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();

    let a = Service::nats(&a_name, &url).await.unwrap();
    let ctx = a.ctx();

    // 相手がいない
    let r = ctx.call::<u32>(&b_name, "double", &1u32).await;
    assert!(matches!(r, Err(CallError::Unreachable(_))), "{r:?}");

    // 相手が起動する前に送ったジョブ
    for i in 0..10 {
        ctx.send(&b_name, "job", &format!("job{i}")).await.unwrap();
    }

    let mut b = Service::nats(&b_name, &url).await.unwrap();
    b.handle("double", |_, x: u32| async move { Ok(x * 2) });
    b.handle("slow", |_, (): ()| async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        Ok(())
    });
    let t = tx.clone();
    b.ordered_jobs().handle_job("job", move |_, s: String| {
        let t = t.clone();
        async move { Ok(t.send(s)?) }
    });
    let t = tx.clone();
    b.on_event(&format!("ev{n}"), move |_, s: String| {
        let t = t.clone();
        async move { Ok(t.send(s)?) }
    });
    let t = tx.clone();
    b.on_durable_event(&format!("dev{n}"), move |_, s: String| {
        let t = t.clone();
        async move { Ok(t.send(s)?) }
    });
    let t = tx.clone();
    b.spawn(move |_| async move { Ok(t.send("ready".to_string())?) });
    let running = tokio::spawn(b.run());

    let mut got = Vec::new();
    while got.len() < 11 {
        got.push(timeout(Duration::from_secs(10), rx.recv()).await.unwrap().unwrap());
    }
    got.retain(|s| s != "ready");
    assert_eq!(got, (0..10).map(|i| format!("job{i}")).collect::<Vec<_>>());

    assert_eq!(ctx.call::<u32>(&b_name, "double", &21u32).await, Ok(42));
    let r = ctx.call_timeout::<()>(&b_name, "slow", &(), Duration::from_millis(100)).await;
    assert!(matches!(r, Err(CallError::Timeout(_))), "{r:?}");

    ctx.emit(&format!("ev{n}"), &"event".to_string()).await.unwrap();
    assert_eq!(timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap(), "event");
    ctx.emit_durable(&format!("dev{n}"), &"durable".to_string()).await.unwrap();
    assert_eq!(timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap(), "durable");

    running.abort();
}
