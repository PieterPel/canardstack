use super::params::{optional_range, parse_any_time_to_utc, parse_usize, result_rows};
use crate::db::sql::{quote as sql_quote, time_predicate};
use crate::query::plan::TimeBounds;
use crate::query::trace::plan_tempo_search;
use crate::query::traceql;
use crate::semantic_labels::{self, LabelScope};
use crate::signal::StorageSignal;
use crate::validation::{ApiError, ApiResult};
use crate::AppState;
use chrono::Utc;
use otlp2records::proto_output::{
    encode_tempo_trace_by_id_response, Attribute, AttributeValue, Resource, ResourceSpans, Scope,
    ScopeSpans, Span, SpanStatus, TraceData,
};
use serde_json::{json, Value};
use std::collections::HashMap;

const INTERACTIVE_RANGE_SECS: i64 = 24 * 60 * 60;

/// SQL expression for a span label, sourced from the semantic-label registry so
/// the Tempo projection and the registry's tag discovery cannot drift apart.
fn span_label(canonical: &str) -> String {
    semantic_labels::label_expr(LabelScope::Spans, canonical)
        .unwrap_or_else(|| panic!("span label {canonical} is registered for spans"))
}

/// Every span of a trace as a row: the columns the Tempo responses need, and its span and
/// resource attributes as JSON text.
fn trace_rows(state: &AppState, trace_id: &str) -> ApiResult<Vec<Value>> {
    validate_trace_id(trace_id)?;
    let to = Utc::now() + chrono::Duration::minutes(10);
    let from = to - chrono::Duration::days(7);
    let mut spans = Vec::new();
    state.queries.run_interactive(&state.storage, |conn, prefix| {
        // duckdb-otlp stores IDs as hex VARCHAR, durations as BIGINT nanoseconds, the span
        // name as `name`, the status message as `status_status_message`, and attributes as
        // JSON objects.
        let sql = format!(
            "SELECT start_time_unix_nano::VARCHAR, lower(trace_id), lower(span_id), lower(parent_span_id), service_name, name, duration_time_unix_nano, status_code, {} AS http_method, {} AS http_status_code, trace_state, kind, status_status_message, scope_name, scope_version, {} AS deployment_environment, {} AS http_route, {} AS exception_type, span_attributes::VARCHAR, resource_attributes::VARCHAR FROM {prefix}{} WHERE lower(trace_id) = lower({}) AND {} ORDER BY start_time_unix_nano ASC LIMIT 20000",
            span_label("http_method"),
            span_label("http_status_code"),
            span_label("deployment_environment"),
            span_label("http_route"),
            span_label("exception_type"),
            StorageSignal::Spans.as_str(),
            sql_quote(trace_id),
            time_predicate("start_time_unix_nano", from, to)
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |row| {
            Ok(json!({
                "timestamp": row.get::<_, String>(0)?,
                "trace_id": row.get::<_, Option<String>>(1)?,
                "span_id": row.get::<_, Option<String>>(2)?,
                "parent_span_id": row.get::<_, Option<String>>(3)?,
                "service_name": row.get::<_, Option<String>>(4)?,
                "span_name": row.get::<_, Option<String>>(5)?,
                "duration": row.get::<_, Option<i64>>(6)?,
                "status_code": row.get::<_, Option<i32>>(7)?,
                "http_method": row.get::<_, Option<String>>(8)?,
                "http_status_code": row.get::<_, Option<i32>>(9)?,
                "trace_state": row.get::<_, Option<String>>(10)?,
                "span_kind": row.get::<_, Option<i32>>(11)?,
                "status_message": row.get::<_, Option<String>>(12)?,
                "scope_name": row.get::<_, Option<String>>(13)?,
                "scope_version": row.get::<_, Option<String>>(14)?,
                "deployment_environment": row.get::<_, Option<String>>(15)?,
                "http_route": row.get::<_, Option<String>>(16)?,
                "exception_type": row.get::<_, Option<String>>(17)?,
                "span_attributes": row.get::<_, Option<String>>(18)?,
                "resource_attributes": row.get::<_, Option<String>>(19)?,
            }))
        })?;
        for row in rows {
            spans.push(row?);
        }
        Ok(())
    })?;
    Ok(spans)
}

/// Spans that share a resource and an instrumentation scope, in the order they first appear.
struct SpanGroup {
    resource: Vec<Attribute>,
    scope_name: String,
    scope_version: String,
    rows: Vec<Value>,
}

fn text<'a>(row: &'a Value, key: &str) -> &'a str {
    row.get(key).and_then(Value::as_str).unwrap_or_default()
}

/// The resource a span belongs to: its stored attributes, with `service.name` and
/// `deployment.environment` from their columns when the attributes lack them.
fn resource_of(row: &Value) -> Vec<Attribute> {
    let mut attributes = json_attributes(row.get("resource_attributes").and_then(Value::as_str));
    for extra in [
        string_attr("service.name", text(row, "service_name")),
        string_attr(
            "deployment.environment",
            text(row, "deployment_environment"),
        ),
    ]
    .into_iter()
    .flatten()
    {
        if !attributes.iter().any(|a| a.key == extra.key) {
            attributes.push(extra);
        }
    }
    attributes
}

fn group_spans(rows: Vec<Value>) -> Vec<SpanGroup> {
    let mut groups: Vec<SpanGroup> = Vec::new();
    for row in rows {
        let resource = resource_of(&row);
        let (scope_name, scope_version) = (text(&row, "scope_name"), text(&row, "scope_version"));
        match groups.iter_mut().find(|g| {
            g.resource == resource && g.scope_name == scope_name && g.scope_version == scope_version
        }) {
            Some(group) => group.rows.push(row),
            None => groups.push(SpanGroup {
                scope_name: scope_name.to_owned(),
                scope_version: scope_version.to_owned(),
                resource,
                rows: vec![row],
            }),
        }
    }
    groups
}

/// A stored attribute object (`{"db.statement": "SELECT ...", "http.response.status_code": 200}`)
/// as OTLP attributes. Nested values keep their JSON text.
pub(super) fn json_attributes(raw: Option<&str>) -> Vec<Attribute> {
    let Some(Value::Object(map)) = raw.and_then(|raw| serde_json::from_str(raw).ok()) else {
        return Vec::new();
    };
    map.into_iter()
        .filter_map(|(key, value)| {
            let value = match value {
                Value::Null => return None,
                Value::String(s) => AttributeValue::String(s),
                Value::Bool(b) => AttributeValue::Bool(b),
                Value::Number(n) => match n.as_i64() {
                    Some(i) => AttributeValue::Int(i),
                    None => AttributeValue::Double(n.as_f64().unwrap_or_default()),
                },
                other => AttributeValue::String(other.to_string()),
            };
            Some(Attribute { key, value })
        })
        .collect()
}

fn otlp_json_attributes(attributes: &[Attribute]) -> Value {
    Value::Array(
        attributes
            .iter()
            .map(|a| {
                let value = match &a.value {
                    AttributeValue::String(s) => json!({"stringValue": s}),
                    AttributeValue::Int(i) => json!({"intValue": i.to_string()}),
                    AttributeValue::Bool(b) => json!({"boolValue": b}),
                    AttributeValue::Double(d) => json!({"doubleValue": d}),
                    AttributeValue::Bytes(bytes) => json!({"stringValue": format!("{bytes:?}")}),
                };
                json!({"key": a.key, "value": value})
            })
            .collect(),
    )
}

pub fn tempo_trace(state: &AppState, trace_id: &str) -> ApiResult<Value> {
    let batches: Vec<Value> = group_spans(trace_rows(state, trace_id)?)
        .into_iter()
        .map(|group| {
            json!({
                "resource": {"attributes": otlp_json_attributes(&group.resource)},
                "instrumentationLibrarySpans": [{
                    "instrumentationLibrary": {"name": group.scope_name, "version": group.scope_version},
                    "spans": group.rows.into_iter().map(tempo_span).collect::<Vec<_>>()
                }]
            })
        })
        .collect();
    Ok(json!({ "batches": batches }))
}

pub fn tempo_trace_proto(state: &AppState, trace_id: &str) -> ApiResult<Vec<u8>> {
    let resource_spans = group_spans(trace_rows(state, trace_id)?)
        .into_iter()
        .map(|group| ResourceSpans {
            resource: Resource {
                attributes: group.resource,
            },
            scope_spans: vec![ScopeSpans {
                scope: Scope {
                    name: group.scope_name,
                    version: group.scope_version,
                    attributes: vec![],
                },
                spans: group.rows.into_iter().map(tempo_proto_span).collect(),
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        })
        .collect();
    encode_tempo_trace_by_id_response(TraceData { resource_spans }).map_err(|err| {
        ApiError::new(
            500,
            "internal_error",
            format!("encode Tempo trace response: {err}"),
        )
    })
}

pub fn tempo_search(state: &AppState, params: &HashMap<String, String>) -> ApiResult<Value> {
    let (from, to) = optional_range(params, INTERACTIVE_RANGE_SECS)?;
    let limit = parse_usize(params.get("limit"), 20, 1000)?;
    if let Some(q) = params
        .get("q")
        .or_else(|| params.get("query"))
        .filter(|q| !q.trim().is_empty())
    {
        return traceql_search(state, params, q, from, to, limit);
    }
    let plan = plan_tempo_search(params, TimeBounds { from, to }, limit)?;
    let rows = state.queries.execute_trace_search(&state.storage, &plan)?;
    let traces = result_rows(&rows)
        .into_iter()
        .map(|row| {
            let start_time_unix_nano = row
                .get("start_time")
                .and_then(Value::as_str)
                .and_then(parse_any_time_to_utc)
                .and_then(|time| time.timestamp_nanos_opt())
                .map(|nanos| nanos.to_string())
                .unwrap_or_default();
            let matched = row
                .get("matched_spans")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            // v2 stores `duration_time_unix_nano` in nanoseconds; Tempo
            // wants milliseconds.
            let duration_ns = row.get("duration").and_then(Value::as_i64).unwrap_or(0);
            json!({
                "traceID": row.get("trace_id").and_then(Value::as_str).unwrap_or_default(),
                "startTimeUnixNano": start_time_unix_nano,
                "rootServiceName": row.get("service_name").and_then(Value::as_str),
                "rootTraceName": row.get("span_name").and_then(Value::as_str),
                "spanSet": {"spans": [], "matched": matched},
                "spanSets": [{"spans": [], "matched": matched}],
                "durationMs": duration_ns / 1_000_000
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({"traces": traces, "metrics": {"inspectedTraces": traces.len(), "completedJobs": 1}}))
}

/// Tempo prints trace IDs without leading zeros.
fn trimmed_id(id: &str) -> &str {
    let trimmed = id.trim_start_matches('0');
    if trimmed.is_empty() {
        "0"
    } else {
        trimmed
    }
}

fn traceql_search(
    state: &AppState,
    params: &HashMap<String, String>,
    q: &str,
    from: chrono::DateTime<Utc>,
    to: chrono::DateTime<Utc>,
    limit: usize,
) -> ApiResult<Value> {
    let spss = parse_usize(params.get("spss"), 3, 1000)?;
    let query = traceql::parse(q)?;
    let hits = traceql::search(
        &state.queries,
        &state.storage,
        &query,
        from,
        to,
        limit,
        spss,
    )?;
    let traces: Vec<Value> = hits
        .iter()
        .map(|hit| {
            let sets: Vec<Value> = hit
                .sets
                .iter()
                .map(|set| {
                    let spans: Vec<Value> = set
                        .spans
                        .iter()
                        .map(|s| {
                            let mut span = json!({
                                "spanID": s.span_id,
                                "startTimeUnixNano": s.start_ns.to_string(),
                                "durationNanos": s.duration_ns.to_string(),
                            });
                            if !s.name.is_empty() {
                                span["name"] = json!(s.name);
                            }
                            if !s.attributes.is_empty() {
                                span["attributes"] = s
                                    .attributes
                                    .iter()
                                    .map(|(key, value)| json!({"key": key, "value": label_value(value)}))
                                    .collect();
                            }
                            span
                        })
                        .collect();
                    json!({"spans": spans, "matched": set.matched})
                })
                .collect();
            let mut trace = json!({
                "traceID": trimmed_id(&hit.trace_id),
                "startTimeUnixNano": hit.start_ns.to_string(),
                "durationMs": hit.duration_ns / 1_000_000,
                "spanSet": sets.first(),
                "spanSets": sets,
            });
            if !hit.root_service.is_empty() {
                trace["rootServiceName"] = json!(hit.root_service);
            }
            if !hit.root_name.is_empty() {
                trace["rootTraceName"] = json!(hit.root_name);
            }
            trace
        })
        .collect();
    Ok(
        json!({"traces": traces, "metrics": {"inspectedTraces": traces.len(), "completedJobs": 1, "totalJobs": 1}}),
    )
}

/// `10s`, `1m`, `500ms`, `1h` or plain seconds, in nanoseconds.
fn parse_step_ns(raw: &str) -> ApiResult<i64> {
    let (number, unit) = match raw.find(|c: char| c.is_ascii_alphabetic()) {
        Some(at) => raw.split_at(at),
        None => (raw, "s"),
    };
    let unit_ns: f64 = match unit {
        "ns" => 1.0,
        "us" | "µs" => 1e3,
        "ms" => 1e6,
        "s" => 1e9,
        "m" => 6e10,
        "h" => 3.6e12,
        _ => -1.0,
    };
    match number.parse::<f64>() {
        Ok(n) if unit_ns > 0.0 && n > 0.0 => Ok((n * unit_ns).round() as i64),
        _ => Err(ApiError::new(
            400,
            "invalid_step",
            "step must be a positive duration such as 10s or 1m",
        )),
    }
}

fn label_value(value: &traceql::Val) -> Value {
    use traceql::ast::{Kind, Status};
    use traceql::Val;
    match value {
        Val::Str(s) => json!({"stringValue": s}),
        Val::Int(v) => json!({"intValue": v.to_string()}),
        Val::Float(v) => json!({"doubleValue": v}),
        Val::Bool(v) => json!({"boolValue": v}),
        Val::Dur(v) => json!({"stringValue": format!("{v}ns")}),
        Val::Status(s) => {
            json!({"stringValue": match s { Status::Ok => "ok", Status::Error => "error", Status::Unset => "unset" }})
        }
        Val::Kind(k) => json!({"stringValue": match k {
            Kind::Unspecified => "unspecified",
            Kind::Internal => "internal",
            Kind::Server => "server",
            Kind::Client => "client",
            Kind::Producer => "producer",
            Kind::Consumer => "consumer",
        }}),
    }
}

/// `/api/metrics/query_range`: a TraceQL metrics query over a time range.
pub fn tempo_metrics_range(state: &AppState, params: &HashMap<String, String>) -> ApiResult<Value> {
    let q = params
        .get("q")
        .or_else(|| params.get("query"))
        .filter(|q| !q.trim().is_empty())
        .ok_or_else(|| ApiError::new(400, "missing_parameter", "q is required"))?;
    let query = traceql::parse(q)?;
    if !matches!(
        query.kind,
        traceql::ast::QueryKind::Metrics(_) | traceql::ast::QueryKind::MetricsMath { .. }
    ) {
        return Err(ApiError::new(400, "bad_data", "not a metrics query"));
    }
    let (from, to) = optional_range(params, INTERACTIVE_RANGE_SECS)?;
    let step_ns = match params.get("step").filter(|s| !s.is_empty()) {
        Some(step) => parse_step_ns(step)?,
        None => (((to - from).num_seconds() / 100).max(1)) * 1_000_000_000,
    };
    let start_ns = from.timestamp_nanos_opt().unwrap_or_default();
    let end_ns = to.timestamp_nanos_opt().unwrap_or_default();
    let range = traceql::MetricsRange::new(start_ns, end_ns, step_ns)?;
    let series = traceql::evaluate_metrics(&state.queries, &state.storage, &query.kind, range)?;
    // Like Tempo, a series without any sample is left out.
    let series: Vec<Value> = series
        .iter()
        .filter_map(|s| {
            let labels: Vec<Value> = s
                .labels
                .iter()
                .map(|(k, v)| json!({"key": k, "value": label_value(v)}))
                .collect();
            let samples: Vec<Value> = s
                .samples
                .iter()
                .enumerate()
                .filter_map(|(i, v)| {
                    let v = (*v)?;
                    (!v.is_nan()).then(
                        || json!({"timestampMs": range.timestamp_ms(i).to_string(), "value": v}),
                    )
                })
                .collect();
            (!samples.is_empty()).then(|| json!({"labels": labels, "samples": samples}))
        })
        .collect();
    Ok(
        json!({"series": series, "metrics": {"completedJobs": 1, "totalJobs": 1}, "step": step_ns.to_string()}),
    )
}

pub fn tempo_tags() -> Value {
    json!({"tagNames": semantic_labels::tempo_tag_names()})
}

pub fn tempo_tag_values(
    state: &AppState,
    tag: &str,
    params: &HashMap<String, String>,
) -> ApiResult<Value> {
    if matches!(
        tag,
        "" | "duration" | "min-duration" | "max-duration" | "duration_ms"
    ) {
        return Ok(json!({"tagValues": []}));
    }

    let (from, to) = optional_range(params, INTERACTIVE_RANGE_SECS)?;
    let values = state
        .metadata
        .tempo_tag_values(&state.queries, &state.storage, tag, from, to)?;
    Ok(json!({"tagValues": values}))
}
/// A span's stored attributes, with the ones canardstack derives from its columns when the
/// stored ones lack them.
fn span_attributes_of(row: &Value) -> Vec<Attribute> {
    let mut attributes = json_attributes(row.get("span_attributes").and_then(Value::as_str));
    let derived = [
        string_attr("http.request.method", text(row, "http_method")),
        int_attr(
            "http.response.status_code",
            row.get("http_status_code").and_then(Value::as_i64),
        ),
        string_attr("http.route", text(row, "http_route")),
        string_attr("exception.type", text(row, "exception_type")),
    ];
    for extra in derived.into_iter().flatten() {
        if !attributes.iter().any(|a| a.key == extra.key) {
            attributes.push(extra);
        }
    }
    attributes
}

pub(super) fn tempo_span(row: Value) -> Value {
    let span_id = row
        .get("span_id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let trace_id = row
        .get("trace_id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let start = row
        .get("timestamp")
        .and_then(Value::as_str)
        .and_then(parse_any_time_to_utc)
        .unwrap_or_else(Utc::now);
    // v2: `duration_time_unix_nano` lands in the span JSON as nanoseconds
    // under the stable `duration` key; downstream just adds it to start_nanos.
    let duration_ns = row.get("duration").and_then(Value::as_i64).unwrap_or(0);
    let start_nanos = start
        .timestamp_nanos_opt()
        .unwrap_or_else(|| start.timestamp_micros() * 1000);
    json!({
        "traceId": trace_id,
        "spanId": span_id,
        "parentSpanId": row.get("parent_span_id").and_then(Value::as_str).unwrap_or_default(),
        "name": row.get("span_name").and_then(Value::as_str).unwrap_or_default(),
        "kind": "SPAN_KIND_UNSPECIFIED",
        "startTimeUnixNano": start_nanos.to_string(),
        "endTimeUnixNano": (start_nanos + duration_ns).to_string(),
        "attributes": otlp_json_attributes(&span_attributes_of(&row)),
        "status": {"code": row.get("status_code").and_then(Value::as_i64).unwrap_or_default()}
    })
}

pub(super) fn tempo_proto_span(row: Value) -> Span {
    let start = row
        .get("timestamp")
        .and_then(Value::as_str)
        .and_then(parse_any_time_to_utc)
        .unwrap_or_else(Utc::now);
    let start_nanos = start
        .timestamp_nanos_opt()
        .unwrap_or_else(|| start.timestamp_micros() * 1000) as u64;
    // v2: `duration_time_unix_nano` is BIGINT nanoseconds; clamp negatives
    // before widening to u64 the same way the millisecond path used to.
    let duration_ns = row
        .get("duration")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0) as u64;
    let status_code = row
        .get("status_code")
        .and_then(Value::as_i64)
        .map(|code| {
            if code == 2 {
                2
            } else if code == 1 {
                1
            } else {
                0
            }
        })
        .unwrap_or(0);

    Span {
        trace_id_hex: row
            .get("trace_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        span_id_hex: row
            .get("span_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        trace_state: row
            .get("trace_state")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        parent_span_id_hex: row
            .get("parent_span_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
        flags: 0,
        name: row
            .get("span_name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        kind: row
            .get("span_kind")
            .and_then(Value::as_i64)
            .map(|kind| kind as i32)
            .unwrap_or(0),
        start_time_unix_nano: start_nanos,
        end_time_unix_nano: start_nanos + duration_ns,
        attributes: span_attributes_of(&row),
        dropped_attributes_count: 0,
        dropped_events_count: 0,
        dropped_links_count: 0,
        status: SpanStatus {
            message: row
                .get("status_message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            code: status_code,
        },
    }
}

pub(super) fn string_attr(key: &str, value: &str) -> Option<Attribute> {
    if value.is_empty() {
        return None;
    }
    Some(Attribute {
        key: key.to_string(),
        value: AttributeValue::String(value.to_string()),
    })
}

pub(super) fn int_attr(key: &str, value: Option<i64>) -> Option<Attribute> {
    value.map(|value| Attribute {
        key: key.to_string(),
        value: AttributeValue::Int(value),
    })
}

pub(super) fn validate_trace_id(trace_id: &str) -> ApiResult<()> {
    if trace_id.chars().all(|c| c.is_ascii_hexdigit()) && matches!(trace_id.len(), 16 | 32) {
        Ok(())
    } else {
        Err(ApiError::new(
            400,
            "invalid_trace_id",
            "traceID must be 16 or 32 hex characters",
        ))
    }
}
