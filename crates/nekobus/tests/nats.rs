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

/// prefix が違えば、同じサービス名でも混ざらない。
#[tokio::test]
async fn prefixes_are_separate() {
    let Ok(url) = std::env::var("NEKOBUS_TEST_NATS") else { return };
    let n = std::process::id();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let mut ctxs = Vec::new();
    for p in ["p1", "p2"] {
        let mut s = Service::nats("same", &url).await.unwrap();
        s.prefix(&format!("{p}_{n}"));
        s.handle("who", move |_, (): ()| async move { Ok(p.to_string()) });
        let t = tx.clone();
        s.handle_job("job", move |_, v: String| {
            let t = t.clone();
            async move { Ok(t.send(format!("{p} job {v}"))?) }
        });
        let t = tx.clone();
        s.on_event("ev", move |_, v: String| {
            let t = t.clone();
            async move { Ok(t.send(format!("{p} ev {v}"))?) }
        });
        let t = tx.clone();
        s.on_durable_event("dev", move |_, v: String| {
            let t = t.clone();
            async move { Ok(t.send(format!("{p} dev {v}"))?) }
        });
        let t = tx.clone();
        s.spawn(move |_| async move { Ok(t.send("ready".into())?) });
        ctxs.push((p, s.ctx()));
        tokio::spawn(s.run());
        assert_eq!(timeout(Duration::from_secs(10), rx.recv()).await.unwrap().unwrap(), "ready");
    }
    for (p, ctx) in ctxs {
        // 自分宛ては通信路を通らないので、別のサービスから呼ぶ
        let mut other = Service::nats("other", &url).await.unwrap();
        other.prefix(&format!("{p}_{n}"));
        assert_eq!(other.ctx().call::<String>("same", "who", &()).await, Ok(p.to_string()));
        ctx.send("same", "job", &p).await.unwrap();
        ctx.emit("ev", &p).await.unwrap();
        ctx.emit_durable("dev", &p).await.unwrap();
        let mut got = Vec::new();
        for _ in 0..3 {
            got.push(timeout(Duration::from_secs(10), rx.recv()).await.unwrap().unwrap());
        }
        got.sort();
        assert_eq!(got, [format!("{p} dev {p}"), format!("{p} ev {p}"), format!("{p} job {p}")]);
    }
    assert!(timeout(Duration::from_millis(500), rx.recv()).await.is_err());

    // 指定しなければ既定の prefix になり、どちらにも届かない
    let plain = Service::nats("other", &url).await.unwrap();
    let r = plain.ctx().call::<String>("same", "who", &()).await;
    assert!(matches!(r, Err(CallError::Unreachable(_))), "{r:?}");
}
