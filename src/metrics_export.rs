//! Push canardstack's own metrics to an OTLP collector (OTLP/HTTP, protobuf).
//!
//! For a canardstack that scales to zero: a scraper would keep it awake, a push
//! only reports while it runs. Configured with the standard OpenTelemetry
//! variables: `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` (or `OTEL_EXPORTER_OTLP_ENDPOINT`
//! plus `/v1/metrics`), `OTEL_METRIC_EXPORT_INTERVAL` (ms), `OTEL_SERVICE_NAME`
//! and `OTEL_RESOURCE_ATTRIBUTES`. No endpoint, no push.

use crate::http::record_point_in_time_gauges;
use crate::metrics::{Histogram, MetricId, Registry, DURATION_BUCKETS};
use crate::AppState;
use anyhow::{Context, Result};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{
    metric, number_data_point, AggregationTemporality, Gauge, Histogram as OtlpHistogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use std::collections::BTreeMap;
use std::env;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);
const PUSH_TIMEOUT: Duration = Duration::from_secs(10);

pub struct MetricsExporter {
    endpoint: String,
    interval: Duration,
    resource: Vec<(String, String)>,
    started_unix_nano: u64,
    client: reqwest::Client,
}

impl MetricsExporter {
    /// The exporter the environment asks for, or None without an endpoint.
    pub fn from_env() -> Result<Option<Self>> {
        let endpoint = match (
            non_empty("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"),
            non_empty("OTEL_EXPORTER_OTLP_ENDPOINT"),
        ) {
            (Some(endpoint), _) => endpoint,
            (None, Some(base)) => format!("{}/v1/metrics", base.trim_end_matches('/')),
            (None, None) => return Ok(None),
        };
        let interval = non_empty("OTEL_METRIC_EXPORT_INTERVAL")
            .map(|ms| {
                ms.parse::<u64>()
                    .map(Duration::from_millis)
                    .context("OTEL_METRIC_EXPORT_INTERVAL must be milliseconds")
            })
            .transpose()?
            .unwrap_or(DEFAULT_INTERVAL);
        let service_name =
            non_empty("OTEL_SERVICE_NAME").unwrap_or_else(|| "canardstack".to_string());
        let mut resource =
            parse_resource_attributes(&non_empty("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default());
        resource.retain(|(key, _)| key != "service.name");
        resource.push(("service.name".to_string(), service_name));
        resource.push((
            "service.version".to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
        ));
        let client = reqwest::Client::builder()
            .timeout(PUSH_TIMEOUT)
            .build()
            .context("build the OTLP metrics client")?;
        Ok(Some(Self {
            endpoint,
            interval,
            resource,
            started_unix_nano: unix_nano(SystemTime::now()),
            client,
        }))
    }

    /// Push every interval until the task is dropped.
    pub async fn run(self: Arc<Self>, state: Arc<AppState>) {
        let mut ticks = tokio::time::interval(self.interval);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            self.push(&state).await;
        }
    }

    /// One push; a failure is logged, never fatal.
    pub async fn push(&self, state: &Arc<AppState>) {
        let refreshed = Arc::clone(state);
        let registry = tokio::task::spawn_blocking(move || {
            record_point_in_time_gauges(&refreshed);
            refreshed.metrics.registry()
        })
        .await;
        let registry = match registry {
            Ok(registry) => registry,
            Err(err) => {
                tracing::warn!(event = "metrics_export_failed", error = %err);
                return;
            }
        };
        let body = self.request(&registry).encode_to_vec();
        let sent = self
            .client
            .post(&self.endpoint)
            .header("content-type", "application/x-protobuf")
            .body(body)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status);
        if let Err(err) = sent {
            tracing::warn!(event = "metrics_export_failed", endpoint = %self.endpoint, error = %err);
        }
    }

    fn request(&self, registry: &Registry) -> ExportMetricsServiceRequest {
        let now = unix_nano(SystemTime::now());
        let start = self.started_unix_nano;
        let cumulative = AggregationTemporality::Cumulative as i32;

        let sums = grouped(&registry.counters, |id, value| {
            number_point(
                id,
                start,
                now,
                number_data_point::Value::AsInt(*value as i64),
            )
        })
        .map(|(name, data_points)| {
            named(
                name,
                metric::Data::Sum(Sum {
                    data_points,
                    aggregation_temporality: cumulative,
                    is_monotonic: true,
                }),
            )
        });
        let gauges = grouped(&registry.gauges, |id, value| {
            number_point(id, start, now, number_data_point::Value::AsDouble(*value))
        })
        .map(|(name, data_points)| named(name, metric::Data::Gauge(Gauge { data_points })));
        let histograms = grouped(&registry.histograms, |id, histogram| {
            histogram_point(id, histogram, start, now)
        })
        .map(|(name, data_points)| {
            named(
                name,
                metric::Data::Histogram(OtlpHistogram {
                    data_points,
                    aggregation_temporality: cumulative,
                }),
            )
        });
        let metrics = sums.chain(gauges).chain(histograms).collect();

        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: self
                        .resource
                        .iter()
                        .map(|(key, value)| attribute(key, value))
                        .collect(),
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "canardstack".to_string(),
                        version: env!("CARGO_PKG_VERSION").to_string(),
                        ..Default::default()
                    }),
                    metrics,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    }
}

/// The series of one registry map, as data points per metric name.
fn grouped<V, P>(
    series: &BTreeMap<MetricId, V>,
    point: impl Fn(&MetricId, &V) -> P,
) -> impl Iterator<Item = (String, Vec<P>)> {
    let mut by_name: BTreeMap<String, Vec<P>> = BTreeMap::new();
    for (id, value) in series {
        by_name
            .entry(id.name.clone())
            .or_default()
            .push(point(id, value));
    }
    by_name.into_iter()
}

fn named(name: String, data: metric::Data) -> Metric {
    Metric {
        name,
        data: Some(data),
        ..Default::default()
    }
}

fn number_point(
    id: &MetricId,
    start: u64,
    now: u64,
    value: number_data_point::Value,
) -> NumberDataPoint {
    NumberDataPoint {
        attributes: labels(id),
        start_time_unix_nano: start,
        time_unix_nano: now,
        value: Some(value),
        ..Default::default()
    }
}

fn histogram_point(
    id: &MetricId,
    histogram: &Histogram,
    start: u64,
    now: u64,
) -> HistogramDataPoint {
    HistogramDataPoint {
        attributes: labels(id),
        start_time_unix_nano: start,
        time_unix_nano: now,
        count: histogram.count,
        sum: Some(histogram.sum),
        bucket_counts: histogram.bucket_counts.to_vec(),
        explicit_bounds: DURATION_BUCKETS.to_vec(),
        ..Default::default()
    }
}

fn labels(id: &MetricId) -> Vec<KeyValue> {
    id.labels
        .iter()
        .map(|(key, value)| attribute(key, value))
        .collect()
}

fn attribute(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_string())),
        }),
    }
}

/// `key=value,key=value`, as the OpenTelemetry spec writes it.
fn parse_resource_attributes(raw: &str) -> Vec<(String, String)> {
    raw.split(',')
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, value)| (key.trim().to_string(), value.trim().to_string()))
        .filter(|(key, _)| !key.is_empty())
        .collect()
}

fn non_empty(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn unix_nano(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::{MetricName, Metrics};

    fn exporter() -> MetricsExporter {
        MetricsExporter {
            endpoint: "http://collector/v1/metrics".to_string(),
            interval: DEFAULT_INTERVAL,
            resource: vec![("service.name".to_string(), "canardstack".to_string())],
            started_unix_nano: 1,
            client: reqwest::Client::new(),
        }
    }

    #[test]
    fn each_kind_becomes_its_otlp_counterpart() {
        let metrics = Metrics::default();
        metrics.query_request("/api/v1/query", 200, "ok", 0.3);
        metrics.query_request("/api/v1/query", 200, "ok", 2.0);
        metrics.gauge(
            MetricName::AdmissionCapacity,
            &[("admission", "query_cheap")],
            2.0,
        );

        let request = exporter().request(&metrics.registry());
        let scope = &request.resource_metrics[0].scope_metrics[0];
        let find = |name: &str| {
            scope
                .metrics
                .iter()
                .find(|m| m.name == name)
                .and_then(|m| m.data.clone())
                .unwrap_or_else(|| panic!("{name} missing"))
        };

        let metric::Data::Sum(requests) = find("canardstack_query_requests_total") else {
            panic!("requests are a sum");
        };
        assert!(requests.is_monotonic);
        assert_eq!(
            requests.data_points[0].value,
            Some(number_data_point::Value::AsInt(2))
        );

        let metric::Data::Histogram(durations) = find("canardstack_query_duration_seconds") else {
            panic!("durations are a histogram");
        };
        let point = &durations.data_points[0];
        assert_eq!(point.count, 2);
        assert_eq!(point.explicit_bounds.len() + 1, point.bucket_counts.len());
        assert_eq!(point.bucket_counts.iter().sum::<u64>(), 2);

        assert!(matches!(
            find("canardstack_admission_capacity"),
            metric::Data::Gauge(_)
        ));
    }

    #[test]
    fn resource_attributes_follow_the_spec_format() {
        assert_eq!(
            parse_resource_attributes("service.namespace=lake, deployment.environment=dev,bad"),
            vec![
                ("service.namespace".to_string(), "lake".to_string()),
                ("deployment.environment".to_string(), "dev".to_string()),
            ]
        );
    }
}
