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
use tower_layer::Layer;
use tower_service::Service;
use tracing::warn;

const GRPC_STATUS_HEADER: HeaderName = HeaderName::from_static("grpc-status");

#[derive(Clone)]
struct Metrics {
    duration: Histogram<f64>,
    requests: Counter<u64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            duration: meter
                .f64_histogram("grpc.server.duration")
                .with_unit("ms")
                .with_description("Duration of inbound gRPC requests.")
                .build(),
            requests: meter
                .u64_counter("grpc.server.requests")
                .with_description("Number of inbound gRPC requests.")
                .build(),
        }
    }

    fn record(&self, attributes: &[KeyValue], elapsed: Duration) {
        self.requests.add(1, attributes);
        self.duration
            .record(elapsed.as_secs_f64() * 1000.0, attributes);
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
        let attribute_result = request_attributes(request.uri().path());
        let metrics = self.metrics.clone();
        let start = Instant::now();
        let future = self.inner.call(request);

        Box::pin(async move {
            let response = future.await?;
            let elapsed = start.elapsed();

            match (|| {
                let mut attributes = attribute_result?;

                // Unary responses, including handler errors, carry their gRPC
                // status in the headers. A failure while sending the response
                // body — a server streaming error, or a message that fails to
                // encode — arrives in the trailers instead and is reported as
                // a missing status here.
                attributes.push(KeyValue::new(
                    "grpc.status",
                    get_status(response.headers())?,
                ));

                Ok::<_, MetricError>(attributes)
            })() {
                Ok(attributes) => metrics.record(&attributes, elapsed),
                Err(error) => warn!(%error, "invalid gRPC metric attribute"),
            }

            Ok(response)
        })
    }
}

fn request_attributes(path: &str) -> Result<Vec<KeyValue>, MetricError> {
    let mut segments = path.trim_start_matches('/').splitn(2, '/');

    let service = segments
        .next()
        .filter(|segment| !segment.is_empty())
        .ok_or(MetricError::MissingService)?;
    let method = segments
        .next()
        .filter(|segment| !segment.is_empty())
        .ok_or(MetricError::MissingMethod)?;

    Ok(vec![
        KeyValue::new("grpc.service", service.to_owned()),
        KeyValue::new("grpc.method", method.to_owned()),
    ])
}

fn get_status(headers: &HeaderMap) -> Result<i64, MetricError> {
    Ok(headers
        .get(&GRPC_STATUS_HEADER)
        .map(|value| Ok::<_, MetricError>(value.to_str()?.parse()?))
        .transpose()?
        .unwrap_or_default())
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
            .find(|metric| metric.name() == "grpc.server.duration")
            .and_then(|metric| match metric.data() {
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                    histogram.data_points().next().cloned()
                }
                _ => None,
            })
    }

    fn request_point(exporter: &InMemoryMetricExporter) -> SumDataPoint<u64> {
        let resource_metrics = exporter.get_finished_metrics().unwrap();

        resource_metrics
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == "grpc.server.requests")
            .and_then(|metric| match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => sum.data_points().next().cloned(),
                _ => None,
            })
            .unwrap()
    }

    mod attributes {
        use super::*;

        #[test]
        fn extract_service_and_method() {
            assert_eq!(
                request_attributes("/gigi.Broker/SubmitOrder").unwrap(),
                vec![
                    KeyValue::new("grpc.service", "gigi.Broker"),
                    KeyValue::new("grpc.method", "SubmitOrder"),
                ],
            );
        }

        #[test]
        fn reject_path_without_service() {
            assert!(matches!(
                request_attributes("/"),
                Err(MetricError::MissingService),
            ));
        }

        #[test]
        fn reject_path_without_method() {
            assert!(matches!(
                request_attributes("/gigi.Broker"),
                Err(MetricError::MissingMethod),
            ));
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

    mod recording {
        use super::*;

        #[test]
        fn record_status_code() {
            let point = duration_point(&served("/gigi.Broker/SubmitOrder", Some(5))).unwrap();

            assert_eq!(point.count(), 1);
            assert!(
                point
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("grpc.method", "SubmitOrder")),
            );
            assert!(
                point
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("grpc.status", 5_i64)),
            );
        }

        #[test]
        fn default_status_code_without_header() {
            assert!(
                duration_point(&served("/gigi.Broker/SubmitOrder", None))
                    .unwrap()
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("grpc.status", 0_i64)),
            );
        }

        #[test]
        fn skip_invalid_path() {
            assert!(duration_point(&served("/health", None)).is_none());
        }

        #[test]
        fn count_requests() {
            let point = request_point(&served("/gigi.Broker/SubmitOrder", Some(0)));

            assert_eq!(point.value(), 1);
            assert!(
                point
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("grpc.method", "SubmitOrder")),
            );
            assert!(
                point
                    .attributes()
                    .any(|attribute| attribute == &KeyValue::new("grpc.status", 0_i64)),
            );
        }
    }
}
