//! Local HTTP fixtures for tests. No external network dependencies.
use super::{Body, Within};
use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use http::{Request, Response};
use http_body_util::{BodyExt, Full, Limited, StreamBody};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use tokio::{net::TcpListener, task::JoinHandle};

pub fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into()).map_err(|e| match e {}).boxed()
}

pub fn stream(data: impl Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static) -> Body {
    Body::new(StreamBody::new(data.map_ok(hyper::body::Frame::data)))
}

pub async fn bytes<B>(response: Response<B>) -> Bytes
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: std::fmt::Debug,
{
    response
        .collect()
        .within("the response body")
        .await
        .unwrap()
        .to_bytes()
}

// Only dispatch complete requests. The gate tests deliberately truncate uploads.
pub fn serve<F, Fut>(listener: TcpListener, handler: F) -> JoinHandle<()>
where
    F: FnOnce(Request<Bytes>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Response<Body>> + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let handler = handler.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<Incoming>| {
                    let handler = handler.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let bytes = Limited::new(body, 32 << 20)
                            .collect()
                            .await
                            .map_err(std::io::Error::other)?
                            .to_bytes();
                        Ok::<_, std::io::Error>(handler(Request::from_parts(parts, bytes)).await)
                    }
                });
                let _ = Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    })
}
