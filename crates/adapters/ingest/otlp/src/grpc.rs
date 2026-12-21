//! OTLP metrics over gRPC: the `MetricsService/Export` method, served as
//! the OTLP/gRPC specification asks (port 4317 by convention), handing each
//! request's message bytes, not a decoded message, to an [`ExportMetrics`]:
//! the bytes are the same `ExportMetricsServiceRequest` an OTLP/HTTP body
//! holds, so the caller decodes them with the same [`Decoder`](crate::Decoder).
//! gzip-compressed messages are accepted (OpenTelemetry exporters' default);
//! the message reaches the caller decompressed.

use std::sync::Arc;

use bytes::{Buf, BufMut};
use tonic::codec::{Codec, CompressionEncoding, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{empty_body, http, Body, BoxFuture, Context, Poll, Service, StdError};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Request, Response, Status};

/// The service's path prefix, as `opentelemetry.proto.collector.metrics.v1`
/// names it.
const SERVICE_NAME: &str = "opentelemetry.proto.collector.metrics.v1.MetricsService";
const EXPORT_PATH: &str = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";

/// What answers an export: the request's `ExportMetricsServiceRequest`
/// bytes in, an encoded `ExportMetricsServiceResponse`
/// ([`export_response_body`](crate::export_response_body)) or a gRPC status
/// out (`InvalidArgument` for a malformed request, `Unavailable` for one
/// the sender should retry).
#[tonic::async_trait]
pub trait ExportMetrics: Send + Sync + 'static {
    async fn export(&self, request: bytes::Bytes) -> Result<Vec<u8>, Status>;
}

/// The gRPC `MetricsService`, for `tonic::transport::Server::add_service`.
pub struct MetricsServiceServer<E> {
    exporter: Arc<E>,
    max_message_bytes: usize,
}

impl<E> MetricsServiceServer<E> {
    /// Serves `exporter`, refusing (`ResourceExhausted`) a message over
    /// `max_message_bytes` once decompressed.
    pub fn new(exporter: Arc<E>, max_message_bytes: usize) -> Self {
        Self {
            exporter,
            max_message_bytes,
        }
    }
}

impl<E> Clone for MetricsServiceServer<E> {
    fn clone(&self) -> Self {
        Self {
            exporter: self.exporter.clone(),
            max_message_bytes: self.max_message_bytes,
        }
    }
}

impl<E> NamedService for MetricsServiceServer<E> {
    const NAME: &'static str = SERVICE_NAME;
}

impl<E, B> Service<http::Request<B>> for MetricsServiceServer<E>
where
    E: ExportMetrics,
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        if request.uri().path() != EXPORT_PATH {
            return Box::pin(async {
                let mut response = http::Response::new(empty_body());
                let headers = response.headers_mut();
                headers.insert(
                    Status::GRPC_STATUS,
                    (tonic::Code::Unimplemented as i32).into(),
                );
                headers.insert(
                    http::header::CONTENT_TYPE,
                    tonic::metadata::GRPC_CONTENT_TYPE,
                );
                Ok(response)
            });
        }
        let export = Export(self.exporter.clone());
        let max_message_bytes = self.max_message_bytes;
        Box::pin(async move {
            let mut grpc = Grpc::new(RawCodec)
                .accept_compressed(CompressionEncoding::Gzip)
                .max_decoding_message_size(max_message_bytes);
            Ok(grpc.unary(export, request).await)
        })
    }
}

struct Export<E>(Arc<E>);

impl<E: ExportMetrics> UnaryService<bytes::Bytes> for Export<E> {
    type Response = Vec<u8>;
    type Future = BoxFuture<Response<Vec<u8>>, Status>;

    fn call(&mut self, request: Request<bytes::Bytes>) -> Self::Future {
        let exporter = self.0.clone();
        Box::pin(async move {
            let reply = exporter.export(request.into_inner()).await?;
            Ok(Response::new(reply))
        })
    }
}

/// Passes messages through as bytes: the request undecoded, the reply
/// already encoded.
struct RawCodec;

impl Codec for RawCodec {
    type Encode = Vec<u8>;
    type Decode = bytes::Bytes;
    type Encoder = RawCodec;
    type Decoder = RawCodec;

    fn encoder(&mut self) -> RawCodec {
        RawCodec
    }

    fn decoder(&mut self) -> RawCodec {
        RawCodec
    }
}

impl Encoder for RawCodec {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, item: Vec<u8>, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put_slice(&item);
        Ok(())
    }
}

impl Decoder for RawCodec {
    type Item = bytes::Bytes;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<bytes::Bytes>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}
