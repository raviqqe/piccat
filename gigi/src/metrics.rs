//! gRPC metrics.

mod error;

use self::error::MetricError;
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use http::{HeaderMap, HeaderName, Request, Response};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};
use std::time::Instant;
use tonic::Code;
use tower_layer::Layer;
use tower_service::Service;
use tracing::warn;

const GRPC_STATUS_HEADER: HeaderName = HeaderName::from_static("grpc-status");

#[derive(Clone)]
struct Metrics {
    duration: Histogram<f64>,
    calls: Counter<u64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            duration: meter
                .f64_histogram("rpc.server.call.duration")
                .with_unit("s")
                .with_description("Duration of inbound RPCs.")
                .build(),
            calls: meter
                .u64_counter("rpc.server.calls")
                .with_description("Number of inbound RPCs.")
                .build(),
        }
    }

    fn record(&self, attributes: &[KeyValue], elapsed: Duration) {
        self.calls.add(1, attributes);
        self.duration.record(elapsed.as_secs_f64(), attributes);
    }
}

/// A gRPC metrics layer.
#[derive(Clone)]
pub struct MetricsLayer {
    metrics: Metrics,
}

impl MetricsLayer {
    /// Creates a layer.
    pub fn new(meter: &Meter) -> Self {
        Self {
            metrics: Metrics::new(meter),
        }
    }
}

impl<S> Layer<S> for MetricsLayer {
    type Service = MetricsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        MetricsService {
            inner,
            metrics: self.metrics.clone(),
        }
    }
}

/// A gRPC metrics service.
#[derive(Clone)]
pub struct MetricsService<S> {
    inner: S,
    metrics: Metrics,
}

impl<S: Service<Request<RequestBody>, Response = Response<ResponseBody>>, RequestBody, ResponseBody>
    Service<Request<RequestBody>> for MetricsService<S>
where
    S::Future: Send + 'static,
{
    type Response = Response<ResponseBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<RequestBody>) -> Self::Future {
        let mut attributes = request_attributes(request.uri().path());
        let metrics = self.metrics.clone();
        let start = Instant::now();
        let future = self.inner.call(request);

        Box::pin(async move {
            let response = future.await?;
            let elapsed = start.elapsed();

            match get_status(response.headers()) {
                Ok(code) => {
                    let name = status_name(code);

                    if code != 0 {
                        attributes.push(KeyValue::new("error.type", name.clone()));
                    }

                    attributes.push(KeyValue::new("rpc.response.status_code", name));
                    metrics.record(&attributes, elapsed);
                }
                Err(error) => warn!(%error, "invalid gRPC metric attribute"),
            }

            Ok(response)
        })
    }
}

fn request_attributes(path: &str) -> Vec<KeyValue> {
    vec![
        KeyValue::new("rpc.system.name", "grpc"),
        KeyValue::new("rpc.method", path.trim_start_matches('/').to_owned()),
    ]
}

fn get_status(headers: &HeaderMap) -> Result<i64, MetricError> {
    Ok(headers
        .get(&GRPC_STATUS_HEADER)
        .map(|value| Ok::<_, MetricError>(value.to_str()?.parse()?))
        .transpose()?
        .unwrap_or_default())
}

fn status_name(code: i64) -> String {
    format!("{:?}", Code::from_i32(code as _))
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::convert::Infallible;
    use futures::{
        executor::block_on,
        future::{Ready, ready},
    };
    use http::HeaderValue;
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        data::{AggregatedMetrics, HistogramDataPoint, MetricData, SumDataPoint},
    };

    #[derive(Clone)]
    struct StubService {
        status_code: Option<i64>,
    }

    impl<B> Service<Request<B>> for StubService {
        type Response = Response<()>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request<B>) -> Self::Future {
            let mut response = Response::new(());

            if let Some(code) = self.status_code {
                response
                    .headers_mut()
                    .insert(&GRPC_STATUS_HEADER, code.to_string().parse().unwrap());
            }

            ready(Ok(response))
        }
    }

    fn request(path: &str) -> Request<()> {
        Request::builder().uri(path).body(()).unwrap()
    }

    fn status_headers(code: i64) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(&GRPC_STATUS_HEADER, code.to_string().parse().unwrap());
        headers
    }

    fn meter_provider() -> (SdkMeterProvider, InMemoryMetricExporter) {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();

        (provider, exporter)
    }

    fn served(path: &str, status_code: Option<i64>) -> InMemoryMetricExporter {
        let (provider, exporter) = meter_provider();
        let mut service =
            MetricsLayer::new(&provider.meter("gigi")).layer(StubService { status_code });

        block_on(async {
            service.call(request(path)).await.unwrap();
        });

        provider.force_flush().unwrap();

        exporter
    }

    fn duration_point(exporter: &InMemoryMetricExporter) -> Option<HistogramDataPoint<f64>> {
        let resource_metrics = exporter.get_finished_metrics().unwrap();

        resource_metrics
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == "rpc.server.call.duration")
            .and_then(|metric| match metric.data() {
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                    histogram.data_points().next().cloned()
                }
                _ => None,
            })
    }

    fn call_point(exporter: &InMemoryMetricExporter) -> SumDataPoint<u64> {
        let resource_metrics = exporter.get_finished_metrics().unwrap();

        resource_metrics
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == "rpc.server.calls")
            .and_then(|metric| match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => sum.data_points().next().cloned(),
                _ => None,
            })
            .unwrap()
    }

    mod attributes {
        use super::*;

        #[test]
        fn extract_method() {
            assert_eq!(
                request_attributes("/gigi.v1.BrokerService/SubmitOrder"),
                vec![
                    KeyValue::new("rpc.system.name", "grpc"),
                    KeyValue::new("rpc.method", "gigi.v1.BrokerService/SubmitOrder"),
                ],
            );
        }
    }

    mod status {
        use super::*;

        #[test]
        fn read_status_code() {
            assert_eq!(get_status(&status_headers(7)).unwrap(), 7);
        }

        #[test]
        fn fall_back_missing_status_code() {
            assert!(matches!(get_status(&HeaderMap::new()), Ok(0)));
        }

        #[test]
        fn reject_non_numeric_status_code() {
            let mut headers = HeaderMap::new();
            headers.insert(&GRPC_STATUS_HEADER, "ok".parse().unwrap());

            assert!(matches!(
                get_status(&headers),
                Err(MetricError::ParseInt(_)),
            ));
        }

        #[test]
        fn reject_non_ascii_status_code() {
            let mut headers = HeaderMap::new();
            headers.insert(
                &GRPC_STATUS_HEADER,
                HeaderValue::from_bytes(&[0xff]).unwrap(),
            );

            assert!(matches!(
                get_status(&headers),
                Err(MetricError::NonAscii(_)),
            ));
        }
    }

    mod name {
        use super::*;

        #[test]
        fn map_known_code() {
            assert_eq!(status_name(0), "Ok");
            assert_eq!(status_name(14), "Unavailable");
        }

        #[test]
        fn fall_back_unrecognized_code() {
            assert_eq!(status_name(42), "Unknown");
        }
    }

    mod recording {
        use super::*;

        #[test]
        fn record_success() {
            let point =
                duration_point(&served("/gigi.v1.BrokerService/SubmitOrder", None)).unwrap();

            assert_eq!(point.count(), 1);
            assert!(
                point
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("rpc.system.name", "grpc")),
            );
            assert!(point.attributes().any(|attribute| attribute
                == &KeyValue::new("rpc.method", "gigi.v1.BrokerService/SubmitOrder")));
            assert!(
                point
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("rpc.response.status_code", "Ok")),
            );
            assert!(
                point
                    .attributes()
                    .all(|attribute| attribute.key.as_str() != "error.type"),
            );
        }

        #[test]
        fn record_error() {
            let point =
                duration_point(&served("/gigi.v1.BrokerService/SubmitOrder", Some(14))).unwrap();

            assert!(
                point.attributes().any(|attribute| attribute
                    == &KeyValue::new("rpc.response.status_code", "Unavailable"))
            );
            assert!(
                point
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("error.type", "Unavailable")),
            );
        }

        #[test]
        fn count_calls() {
            let point = call_point(&served("/gigi.v1.BrokerService/SubmitOrder", None));

            assert_eq!(point.value(), 1);
            assert!(point.attributes().any(|attribute| attribute
                == &KeyValue::new("rpc.method", "gigi.v1.BrokerService/SubmitOrder")));
        }
    }
}
