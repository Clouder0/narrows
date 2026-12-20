//! A failure decided at the outer or the inner reaches the relay with the
//! deciding site's reason, and every hop counts it under the same name.
pub mod support;
use bytes::Bytes;
use http::Response;
use http_body_util::BodyExt;
use narrows::{InnerService, OuterService, relay};
use std::sync::Arc;
use support::server::{full, serve};
use support::{Within, listener};

struct Stack {
    relay: relay::Relay,
    outer: OuterService,
    inner: Arc<InnerService>,
    target: std::net::SocketAddr,
    closed: std::net::SocketAddr,
    cut: std::net::SocketAddr,
    reset: std::net::SocketAddr,
    // /hold delivers its body length here and never answers.
    held: tokio::sync::mpsc::UnboundedReceiver<usize>,
    inner_task: tokio::task::AbortHandle,
}

// Stop every task, including the embedded worker's blocking store work,
// before the store directory goes.
fn with_store<F: std::future::Future<Output = ()>>(test: impl FnOnce(std::path::PathBuf) -> F) {
    let dir = support::Temp::create();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(test(dir.0.clone()));
    drop(runtime);
}

async fn stack(root: std::path::PathBuf, limits: narrows::OuterLimits) -> Stack {
    let tls = support::localhost_tls();
    let upstream = listener().await;
    let target = upstream.local_addr().unwrap();
    let (hold, held) = tokio::sync::mpsc::unbounded_channel();
    serve(upstream, move |request| async move {
        if request.uri().path() == "/hold" {
            hold.send(request.body().len()).unwrap();
            std::future::pending::<()>().await;
        }
        Response::new(full("ok"))
    });
    // Headers and half the declared body, then the connection closes.
    let cut = listener().await;
    let cut_addr = cut.local_addr().unwrap();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        while let Ok((mut socket, _)) = cut.accept().await {
            let mut request = vec![0; 4096];
            let _ = socket.read(&mut request).await;
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 8\r\n\r\nhalf")
                .await;
        }
    });
    // Accepts, then closes before any response.
    let reset = listener().await;
    let reset_addr = reset.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = reset.accept().await {
            drop(socket);
        }
    });
    // Allowed, but nothing listens there.
    let closed = listener().await.local_addr().unwrap();
    let wan = listener().await;
    let relays = listener().await;
    let worker = narrows::WorkerConfig::new(root, vec![target, closed, cut_addr, reset_addr]);
    let config =
        narrows::InnerConfig::new(wan.local_addr().unwrap(), None, worker, Default::default())
            .unwrap();
    let inner = Arc::new(InnerService::new(config));
    let serving = inner.clone();
    let inner_task =
        tokio::spawn(async move { serving.serve(narrows::WorkerMode::Embedded).await })
            .abort_handle();
    let config = narrows::OuterConfig::new(tls(), None, limits, Default::default()).unwrap();
    let outer = OuterService::new(config);
    let addr = relays.local_addr().unwrap();
    let serving = outer.clone();
    tokio::spawn(async move { serving.serve(relays, wan).await });
    let relay =
        relay::Relay::start(addr.to_string(), "localhost".into(), tls(), None, None).unwrap();
    relay.ready().within("relay.ready()").await.unwrap();
    let stack = Stack {
        relay,
        outer,
        inner,
        target,
        closed,
        cut: cut_addr,
        reset: reset_addr,
        held,
        inner_task,
    };
    async {
        // Read the reply to its CLOSE, so no route stays mapped.
        loop {
            if let Ok(reply) = stack.send(stack.target, "/", "p".into()).await {
                reply.into_body().collect().await.unwrap();
                break;
            }
            tokio::task::yield_now().await;
        }
    }
    .within("a first attempt through the stack")
    .await;
    stack
}

impl Stack {
    async fn send(
        &self,
        target: std::net::SocketAddr,
        path: &str,
        data: Bytes,
    ) -> Result<http::Response<narrows::Body>, relay::Error> {
        let attempt = relay::Attempt {
            tenant: 7,
            session: None,
            headers: Default::default(),
            target: target.into(),
            path: path.parse().unwrap(),
            body: Arc::new(data),
        };
        self.relay.send(attempt, Arc::new(())).await
    }

    // The count of `{outcome, reason}` in one role's failure family.
    fn count(text: &str, family: &str, reason: relay::Reason) -> u64 {
        let key = format!(
            "{family}{{outcome=\"{}\",reason=\"{}\"}} ",
            outcome(reason),
            reason.as_str()
        );
        text.lines()
            .find_map(|l| l.strip_prefix(&key))
            .unwrap_or_else(|| panic!("{key} missing"))
            .parse()
            .unwrap()
    }

    // Every hop that saw the failure counts it once under the same name.
    async fn agree(&self, reason: relay::Reason) {
        let relay = self.relay.report().text;
        assert_eq!(
            Self::count(&relay, "narrows_relay_attempts_total", reason),
            1
        );
        let outer = self.outer.report().text;
        assert_eq!(
            Self::count(&outer, "narrows_outer_failures_total", reason),
            1
        );
        if reason.as_str().starts_with("inner_") {
            let inner = self.inner.report().text;
            assert_eq!(
                Self::count(&inner, "narrows_inner_failures_total", reason),
                1
            );
        }
    }
}

fn outcome(reason: relay::Reason) -> &'static str {
    match reason.outcome() {
        relay::Outcome::Full => "full",
        relay::Outcome::Refused => "refused",
        relay::Outcome::Disconnect => "disconnect",
        relay::Outcome::Error => "error",
        _ => unreachable!(),
    }
}

#[test]
fn a_target_outside_the_allowlist_is_refused_by_the_inner() {
    with_store(|root| async move {
        let s = stack(root, Default::default()).await;
        let outside = listener().await.local_addr().unwrap();
        let error = s.send(outside, "/", "x".into()).await.unwrap_err();
        assert_eq!(error.reason(), Some(relay::Reason::InnerTarget), "{error}");
        assert_eq!(error.outcome(), relay::Outcome::Refused);
        s.agree(relay::Reason::InnerTarget).await;
    })
}

#[test]
fn an_unreachable_upstream_is_a_connect_error() {
    with_store(|root| async move {
        let s = stack(root, Default::default()).await;
        let error = s.send(s.closed, "/", "x".into()).await.unwrap_err();
        assert_eq!(
            error.reason(),
            Some(relay::Reason::InnerUpstreamConnect),
            "{error}"
        );
        s.agree(relay::Reason::InnerUpstreamConnect).await;
    })
}

#[test]
fn an_upstream_body_cut_short_ends_the_response_with_a_read_error() {
    with_store(|root| async move {
        let s = stack(root, Default::default()).await;
        let reply = s.send(s.cut, "/", "x".into()).await.unwrap();
        let error = reply
            .into_body()
            .collect()
            .within("the cut body")
            .await
            .unwrap_err();
        let error = error
            .get_ref()
            .unwrap()
            .downcast_ref::<relay::Error>()
            .unwrap();
        assert_eq!(
            error.reason(),
            Some(relay::Reason::InnerUpstreamRead),
            "{error}"
        );
        s.agree(relay::Reason::InnerUpstreamRead).await;
    })
}

#[test]
fn a_large_upload_beyond_the_deadline_budget_is_refused_at_admission() {
    with_store(|root| async move {
        let limits = narrows::OuterLimits {
            large_share_percent: 1,
            ..Default::default()
        };
        let s = stack(root, limits).await;
        let error = s
            .send(s.target, "/", vec![b'x'; 5_000_000].into())
            .within("the large attempt")
            .await
            .unwrap_err();
        assert_eq!(
            error.reason(),
            Some(relay::Reason::OuterDeadlineAdmit),
            "{error}"
        );
        s.agree(relay::Reason::OuterDeadlineAdmit).await;
    })
}

// R1: the upstream has the whole request when the inner goes away before
// HEADERS. The outer decides outer_lane_lost; the relay, past END, reports
// it as error/relay_after_release so badjack never sends it again.
#[test]
fn a_lost_lane_after_the_body_reached_the_upstream_is_never_retryable() {
    with_store(|root| async move {
        let mut s = stack(root, Default::default()).await;
        let mut held = std::mem::replace(&mut s.held, tokio::sync::mpsc::unbounded_channel().1);
        let body = Bytes::from_static(b"the whole request body");
        let send = s.send(s.target, "/hold", body.clone());
        tokio::pin!(send);
        let delivered = tokio::select! {
            n = held.recv() => n.unwrap(),
            r = &mut send => panic!("ended before the upstream had the body: {:?}", r.err()),
        };
        assert_eq!(delivered, body.len());
        let lost = |s: &Stack| {
            let outer = s.outer.report().text;
            Stack::count(
                &outer,
                "narrows_outer_failures_total",
                relay::Reason::OuterLaneLost,
            )
        };
        let before = lost(&s);
        s.inner_task.abort();
        let error = send.within("the released attempt").await.unwrap_err();
        assert_eq!(
            (error.reason(), error.outcome(), error.detail()),
            (
                Some(relay::Reason::RelayAfterRelease),
                relay::Outcome::Error,
                "outer_lane_lost"
            ),
            "{error}"
        );
        let relay = s.relay.report().text;
        assert_eq!(
            Stack::count(
                &relay,
                "narrows_relay_attempts_total",
                relay::Reason::RelayAfterRelease
            ),
            1
        );
        assert_eq!(lost(&s), before + 1);
    })
}

#[test]
fn an_upstream_that_closes_during_the_request_is_a_write_error() {
    with_store(|root| async move {
        let s = stack(root, Default::default()).await;
        let error = s.send(s.reset, "/", "x".into()).await.unwrap_err();
        assert_eq!(
            error.reason(),
            Some(relay::Reason::InnerUpstreamWrite),
            "{error}"
        );
        s.agree(relay::Reason::InnerUpstreamWrite).await;
    })
}
