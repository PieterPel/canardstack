//! Selector collection and bounded sample fetching.

use super::*;
use crate::db::sql::{quote, time_predicate};
use crate::query::native_histogram::Hist;
use crate::query::prom_labels::{labels_from_row, INSTANCE_SQL, JOB_SQL, SERIES_COLUMNS};
use crate::query::prom_names::{
    le_text, prom_name, stored_name_candidates, Kind, ESCAPED_NAME_SQL, HISTOGRAM_COMPONENTS,
};
use crate::signal::StorageSignal;
use chrono::{TimeZone, Utc};
use std::sync::Arc;

pub(super) struct Req {
    pub(super) key: String,
    vs: VectorSelector,
    window_ms: i64,
    mode: Mode,
}

/// What a request needs from the stored samples.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    /// Every sample of the window.
    Plain,
    /// An instant selector at the top level of the query, which only ever looks at the newest sample
    /// at or before each step: the database then keeps one sample per series and step instead of every
    /// sample of the lookback window. Not inside a subquery, whose steps are finer than the grid's.
    Newest,
    /// A matrix selector under `count_over_time`, `sum_over_time` and the like at the top level: the
    /// database returns, per series, a count, sum, minimum, maximum and last sample for each time
    /// bucket, and the windows are combinations of buckets. See [`bucket_layout`].
    Partial,
}

impl Mode {
    fn suffix(self) -> &'static str {
        match self {
            Mode::Plain => "",
            Mode::Newest => "r",
            Mode::Partial => "p",
        }
    }
}

/// The aggregates of the samples of one series that fall in one time bucket.
pub(super) struct Partial {
    pub(super) bucket: i64,
    pub(super) count: u64,
    pub(super) sum: f64,
    /// Minimum and maximum without NaNs: `+inf` and `-inf` when every sample is NaN, which is what
    /// folding `f64::min` and `f64::max` over such a window gives.
    pub(super) min: f64,
    pub(super) max: f64,
    pub(super) last: f64,
}

/// The most buckets one series may span in a partial fetch; a layout beyond it reads the samples.
const MAX_BUCKETS: i64 = 1_000_000;

fn gcd(a: i64, b: i64) -> i64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

/// Buckets as wide as the greatest common divisor of the step and the range make every window edge a
/// bucket edge: bucket `b` holds the samples in `(origin + b * width, origin + (b + 1) * width]`, where
/// `origin` is the start of the first window, and step `i` covers buckets `[i * per_step, i * per_step +
/// per_window)`. `None` when that would be more than [`MAX_BUCKETS`].
pub(super) fn bucket_layout(grid: &Grid, range_ms: i64) -> Option<BucketLayout> {
    if range_ms <= 0 {
        return None;
    }
    let step = if grid.steps > 1 && grid.step_ms > 0 {
        grid.step_ms
    } else {
        range_ms
    };
    let width = gcd(step, range_ms);
    let (per_step, per_window) = (step / width, range_ms / width);
    let total = (grid.steps as i64 - 1) * per_step + per_window;
    (total <= MAX_BUCKETS).then_some(BucketLayout {
        width,
        per_step,
        per_window,
    })
}

#[derive(Clone, Copy)]
pub(super) struct BucketLayout {
    pub(super) width: i64,
    pub(super) per_step: i64,
    pub(super) per_window: i64,
}

/// One stored series: float samples, or native histogram samples (never both).
pub(super) struct Raw {
    pub(super) labels: Labels,
    pub(super) samples: Vec<(i64, f64)>,
    /// Bucket aggregates instead of samples, for a [`Mode::Partial`] request that could be bucketed.
    pub(super) partials: Vec<Partial>,
    pub(super) hists: Vec<(i64, Arc<Hist>)>,
}

pub(super) fn offset_ms(vs: &VectorSelector) -> i64 {
    match &vs.offset {
        Some(Offset::Pos(d)) => d.as_millis() as i64,
        Some(Offset::Neg(d)) => -(d.as_millis() as i64),
        None => 0,
    }
}

pub(super) fn selector_key(vs: &VectorSelector, window_ms: i64, mode: Mode) -> String {
    format!("{vs}#{window_ms}{}", mode.suffix())
}

/// The range functions that can be answered from [`Partial`]s.
pub(super) fn aggregates_buckets(name: &str) -> bool {
    matches!(
        name,
        "count_over_time"
            | "sum_over_time"
            | "avg_over_time"
            | "min_over_time"
            | "max_over_time"
            | "present_over_time"
            | "last_over_time"
    )
}

/// Subquery step used when `[range:]` leaves it out (Prometheus' default evaluation interval).
pub(super) const DEFAULT_SUBQUERY_STEP_MS: i64 = 60_000;

/// How much further back than the outer grid the selectors inside a subquery must be fetched: the
/// subquery range, its offset, and one step for the alignment of its evaluation times.
pub(super) fn subquery_extra_ms(sq: &SubqueryExpr) -> i64 {
    let off = match &sq.offset {
        Some(Offset::Pos(d)) => d.as_millis() as i64,
        _ => 0,
    };
    let step = sq
        .step
        .map_or(DEFAULT_SUBQUERY_STEP_MS, |d| d.as_millis() as i64);
    sq.range.as_millis() as i64 + off + step
}

pub(super) fn collect(expr: &Expr, out: &mut Vec<Req>) -> ApiResult<()> {
    collect_with(expr, out, 0)
}

fn collect_with(expr: &Expr, out: &mut Vec<Req>, extra: i64) -> ApiResult<()> {
    match expr {
        Expr::VectorSelector(vs) => {
            let mode = if extra == 0 {
                Mode::Newest
            } else {
                Mode::Plain
            };
            push_req(vs, LOOKBACK_MS + extra, mode, out)
        }
        Expr::MatrixSelector(ms) => push_req(
            &ms.vs,
            ms.range.as_millis() as i64 + extra,
            Mode::Plain,
            out,
        ),
        Expr::Call(call) => {
            if let (true, true, Some(Expr::MatrixSelector(ms))) = (
                extra == 0,
                aggregates_buckets(call.func.name),
                call.args.args.first().map(|a| &**a),
            ) {
                return push_req(&ms.vs, ms.range.as_millis() as i64, Mode::Partial, out);
            }
            call.args
                .args
                .iter()
                .try_for_each(|a| collect_with(a, out, extra))
        }
        Expr::Aggregate(agg) => {
            collect_with(&agg.expr, out, extra)?;
            agg.param
                .as_ref()
                .map_or(Ok(()), |p| collect_with(p, out, extra))
        }
        Expr::Binary(b) => {
            collect_with(&b.lhs, out, extra)?;
            collect_with(&b.rhs, out, extra)
        }
        Expr::Paren(p) => collect_with(&p.expr, out, extra),
        Expr::Unary(u) => collect_with(&u.expr, out, extra),
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) => Ok(()),
        Expr::Subquery(sq) => {
            if sq.at.is_some() {
                return Err(unsupported("the @ modifier is not supported"));
            }
            collect_with(&sq.expr, out, extra + subquery_extra_ms(sq))
        }
        _ => Err(unsupported("unsupported expression")),
    }
}

fn push_req(vs: &VectorSelector, window_ms: i64, mode: Mode, out: &mut Vec<Req>) -> ApiResult<()> {
    if vs.at.is_some() {
        return Err(unsupported("the @ modifier is not supported"));
    }
    if !vs.matchers.or_matchers.is_empty() {
        return Err(unsupported("`or` between label matchers is not supported"));
    }
    let key = selector_key(vs, window_ms, mode);
    if !out.iter().any(|r| r.key == key) {
        out.push(Req {
            key,
            vs: vs.clone(),
            window_ms,
            mode,
        });
    }
    Ok(())
}

enum Test {
    Eq(String),
    Ne(String),
    Re(Regex),
    NotRe(Regex),
}

struct Matcher {
    /// Canonical label name, or `__name__`.
    label: String,
    test: Test,
}

impl Matcher {
    fn ok(&self, value: &str) -> bool {
        match &self.test {
            Test::Eq(v) => value == v,
            Test::Ne(v) => value != v,
            Test::Re(r) => r.is_match(value),
            Test::NotRe(r) => !r.is_match(value),
        }
    }
}

pub(super) fn anchored(pattern: &str) -> ApiResult<Regex> {
    Regex::new(&format!("^(?:{pattern})$")).map_err(|e| bad(format!("invalid regex: {e}")))
}

struct Compiled {
    matchers: Vec<Matcher>,
    /// Escaped stored names that could hold the series, when the selector names the metric by
    /// equality. It narrows the SQL; the exact check is on the translated name.
    names: Vec<String>,
    /// Whether the selector can match a histogram series (`_bucket`, `_sum`, `_count`), which are
    /// read from the histogram table: only then is that table scanned.
    histogram: bool,
    /// Whether the selector can match a native histogram (any name that is not `_bucket`, `_sum` or
    /// `_count`).
    native: bool,
}

fn compile(vs: &VectorSelector) -> ApiResult<Compiled> {
    let mut raw: Vec<(String, MatchOp, String)> = vs
        .matchers
        .matchers
        .iter()
        .map(|m| (unescape(&m.name), m.op.clone(), m.value.clone()))
        .collect();
    if let Some(name) = &vs.name {
        let name = unescape(name);
        if !raw
            .iter()
            .any(|(l, op, v)| l == METRIC_NAME && matches!(op, MatchOp::Equal) && *v == name)
        {
            raw.push((METRIC_NAME.to_string(), MatchOp::Equal, name));
        }
    }
    let mut compiled = Compiled {
        matchers: Vec::new(),
        names: Vec::new(),
        histogram: true,
        native: true,
    };
    for (label, op, value) in raw {
        if label == METRIC_NAME && matches!(op, MatchOp::Equal) && compiled.names.is_empty() {
            compiled.names = stored_name_candidates(&value);
            compiled.histogram = HISTOGRAM_COMPONENTS.iter().any(|c| value.ends_with(c));
            compiled.native = !compiled.histogram;
        }
        let test = match op {
            MatchOp::Equal => Test::Eq(value),
            MatchOp::NotEqual => Test::Ne(value),
            MatchOp::Re(_) => Test::Re(anchored(&value)?),
            MatchOp::NotRe(_) => Test::NotRe(anchored(&value)?),
        };
        compiled.matchers.push(Matcher { label, test });
    }
    Ok(compiled)
}

pub(super) fn fetch(
    engine: &QueryEngine,
    storage: &Storage,
    reqs: &[Req],
    grid: &Grid,
) -> ApiResult<HashMap<String, Vec<Raw>>> {
    struct Plan {
        key: String,
        sql: String,
        /// Reads the native histograms; `None` when the selector cannot match one or none are stored.
        native_sql: Option<String>,
        compiled: Compiled,
        /// The rows are bucket aggregates (see [`Mode::Partial`]), not samples.
        partial: bool,
    }
    let has_native = engine.has_exp_histograms(storage);
    let mut plans = Vec::new();
    for req in reqs {
        let compiled = compile(&req.vs)?;
        let off = offset_ms(&req.vs);
        let from = Utc
            .timestamp_millis_opt(grid.start_ms - off - req.window_ms)
            .single()
            .ok_or_else(|| bad("time out of range"))?;
        let to = Utc
            .timestamp_millis_opt(grid.end_ms() - off + 1)
            .single()
            .ok_or_else(|| bad("time out of range"))?;
        let mut filters = vec![time_predicate("time_unix_nano", from, to)];
        if !compiled.names.is_empty() {
            let names = compiled
                .names
                .iter()
                .map(|n| quote(n))
                .collect::<Vec<_>>()
                .join(", ");
            filters.push(format!("{ESCAPED_NAME_SQL} IN ({names})"));
        }
        for m in &compiled.matchers {
            if let Test::Eq(value) = &m.test {
                if value.is_empty() {
                    continue;
                }
                // job and instance are columns; other labels come out of a JSON attribute blob whose
                // keys are sanitised, so those are matched after the fetch.
                match m.label.as_str() {
                    "job" => filters.push(format!("{JOB_SQL} = {}", quote(value))),
                    "instance" => filters.push(format!("{INSTANCE_SQL} = {}", quote(value))),
                    _ => {}
                }
            }
        }
        let select = |signal: StorageSignal| {
            format!(
                "SELECT name, concat_ws(chr(31), coalesce(service_name, ''), coalesce(service_namespace, ''), coalesce(service_instance_id, ''), coalesce(CAST(resource_attributes AS VARCHAR), ''), coalesce(scope_name, ''), coalesce(CAST(metric_attributes AS VARCHAR), '')) AS sid, epoch_ms(time_unix_nano) AS t, coalesce(double_value, int_value::DOUBLE) AS v, {SERIES_COLUMNS}, unit, {}, NULL::VARCHAR AS comp, NULL::DOUBLE AS le FROM {{prefix}}{} WHERE {}",
                match signal {
                    StorageSignal::MetricSum => "is_monotonic",
                    _ => "NULL::BOOLEAN",
                },
                signal.as_str(),
                filters.join(" AND ")
            )
        };
        // A histogram row is `_sum`, `_count` and one cumulative `_bucket` per bound.
        let histogram = |value: &str, comp: &str, le: &str, from: &str, extra: &str| {
            format!(
                "SELECT name, concat_ws(chr(31), coalesce(service_name, ''), coalesce(service_namespace, ''), coalesce(service_instance_id, ''), coalesce(CAST(resource_attributes AS VARCHAR), ''), coalesce(scope_name, ''), coalesce(CAST(metric_attributes AS VARCHAR), '')) AS sid, epoch_ms(time_unix_nano) AS t, {value} AS v, {SERIES_COLUMNS}, unit, NULL::BOOLEAN, '{comp}' AS comp, {le} AS le FROM {{prefix}}{}{from} WHERE {}{extra}",
                StorageSignal::MetricHistogram.as_str(),
                filters.join(" AND ")
            )
        };
        let mut parts = vec![
            select(StorageSignal::MetricGauge),
            select(StorageSignal::MetricSum),
        ];
        if compiled.histogram {
            parts.push(histogram(
                "sum",
                "_sum",
                "NULL::DOUBLE",
                "",
                " AND sum IS NOT NULL",
            ));
            parts.push(histogram(
                "count::DOUBLE",
                "_count",
                "NULL::DOUBLE",
                "",
                " AND count IS NOT NULL",
            ));
            parts.push(histogram(
                "list_sum(bucket_counts[1:i])::DOUBLE",
                "_bucket",
                "CASE WHEN i <= len(explicit_bounds) THEN explicit_bounds[i] END",
                ", UNNEST(range(1, coalesce(len(bucket_counts), 0) + 1)) AS u(i)",
                "",
            ));
        }
        let union = parts.join(" UNION ALL ");
        let mut partial = false;
        let sql = if req.mode == Mode::Partial {
            match bucket_layout(grid, req.window_ms) {
                Some(layout) => {
                    partial = true;
                    // Bucket `b` holds the samples in `(origin + b * width, origin + (b + 1) * width]`;
                    // `origin` is the start of the first window.
                    let origin = grid.start_ms - off - req.window_ms;
                    let bucket = format!("((t - {origin} - 1) // {})", layout.width);
                    format!(
                        "SELECT *, {bucket} AS b, count(*) OVER w AS cnt, sum(v) OVER w AS sm, \
                         coalesce(min(v) FILTER (WHERE NOT isnan(v)) OVER w, 'inf'::DOUBLE) AS mn, \
                         coalesce(max(v) FILTER (WHERE NOT isnan(v)) OVER w, '-inf'::DOUBLE) AS mx \
                         FROM (SELECT * FROM ({union}) WHERE v IS NOT NULL AND t > {origin}) \
                         WINDOW w AS (PARTITION BY name, sid, comp, le, {bucket}) \
                         QUALIFY row_number() OVER (PARTITION BY name, sid, comp, le, {bucket} ORDER BY t DESC) = 1 LIMIT {}",
                        MAX_SAMPLES + 1
                    )
                }
                None => format!("{union} LIMIT {}", MAX_SAMPLES + 1),
            }
        } else if req.mode == Mode::Newest {
            // Step `i` looks at the newest sample at or before `grid.ts(i) - off`, so a sample can
            // only matter if it is the newest of its series in the span of steps it falls in: bucket
            // `b` holds the samples in `(ts(b - 1), ts(b)]`, and the first bucket everything before.
            let bucket = if grid.steps > 1 && grid.step_ms > 0 {
                format!(
                    "(greatest(t + {off} - {}, 0) + {} - 1) // {}",
                    grid.start_ms, grid.step_ms, grid.step_ms
                )
            } else {
                "0".to_string()
            };
            format!(
                "SELECT * FROM ({union}) QUALIFY row_number() OVER (PARTITION BY name, sid, comp, le, {bucket} ORDER BY t DESC) = 1 LIMIT {}",
                MAX_SAMPLES + 1
            )
        } else {
            format!("{union} LIMIT {}", MAX_SAMPLES + 1)
        };
        let native_sql = (has_native && compiled.native).then(|| {
            format!(
                "SELECT name, concat_ws(chr(31), coalesce(service_name, ''), coalesce(service_namespace, ''), coalesce(service_instance_id, ''), coalesce(CAST(resource_attributes AS VARCHAR), ''), coalesce(scope_name, ''), coalesce(CAST(metric_attributes AS VARCHAR), '')) AS sid, epoch_ms(time_unix_nano) AS t, scale, count, sum, zero_count, positive_offset, to_json(positive_bucket_counts), negative_offset, to_json(negative_bucket_counts), {SERIES_COLUMNS}, unit, zero_threshold FROM {{prefix}}{} WHERE {} LIMIT {}",
                StorageSignal::MetricExpHistogram.as_str(),
                filters.join(" AND "),
                MAX_SAMPLES + 1
            )
        });
        plans.push(Plan {
            key: req.key.clone(),
            sql,
            native_sql,
            compiled,
            partial,
        });
    }
    let suffixes = engine.prom_name_suffixes();
    let fetched = engine.run_interactive(storage, |conn, prefix| {
        let mut out: HashMap<String, Vec<Raw>> = HashMap::new();
        let mut total = 0usize;
        for plan in &plans {
            let mut stmt = conn.prepare(&plan.sql.replace("{prefix}", prefix))?;
            let mut rows = stmt.query([])?;
            let mut by_series: HashMap<(String, String), Raw> = HashMap::new();
            while let Some(row) = rows.next()? {
                total += 1;
                if total > MAX_SAMPLES {
                    return Ok(Err(exec_err(format!(
                        "query selects more than {MAX_SAMPLES} samples; narrow the selector or the time range"
                    ))));
                }
                let name: String = row.get(0)?;
                let sid: String = row.get(1)?;
                let t: i64 = row.get(2)?;
                let Some(v) = row.get::<_, Option<f64>>(3)? else {
                    continue;
                };
                let comp: Option<String> = row.get(12)?;
                let kind = match (&comp, row.get::<_, Option<bool>>(11)?) {
                    (Some(_), _) => Kind::Histogram,
                    (None, Some(true)) => Kind::Counter,
                    _ => Kind::Gauge,
                };
                let unit: Option<String> = row.get(10)?;
                let mut name = prom_name(&name, unit.as_deref(), kind, suffixes);
                // Only the bucket series carry `le`; the bound is part of what tells series apart.
                let le = match comp.as_deref() {
                    Some("_bucket") => Some(le_text(row.get::<_, Option<f64>>(13)?)),
                    _ => None,
                };
                if let Some(comp) = &comp {
                    name.push_str(comp);
                }
                let sid = match &le {
                    Some(le) => format!("{sid}{}{le}", '\u{1f}'),
                    None => sid,
                };
                let entry = by_series.entry((name.clone(), sid));
                let raw = match entry {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let col = |i: usize| row.get::<_, Option<String>>(4 + i);
                        let mut labels = labels_from_row(
                            col(0)?.as_deref(),
                            col(1)?.as_deref(),
                            col(2)?.as_deref(),
                            col(3)?.as_deref(),
                            col(4)?.as_deref(),
                            col(5)?.as_deref(),
                        );
                        labels.insert(METRIC_NAME.to_string(), name);
                        if let Some(le) = le {
                            labels.insert("le".to_string(), le);
                        }
                        e.insert(Raw {
                            labels,
                            samples: Vec::new(),
                            partials: Vec::new(),
                            hists: Vec::new(),
                        })
                    }
                };
                if plan.partial {
                    // The row is the newest sample of its bucket, with the bucket's aggregates after it.
                    raw.partials.push(Partial {
                        bucket: row.get(14)?,
                        count: row.get::<_, i64>(15)? as u64,
                        sum: row.get(16)?,
                        min: row.get(17)?,
                        max: row.get(18)?,
                        last: v,
                    });
                } else {
                    raw.samples.push((t, v));
                }
            }
            if let Some(native_sql) = &plan.native_sql {
                let mut stmt = conn.prepare(&native_sql.replace("{prefix}", prefix))?;
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    total += 1;
                    if total > MAX_SAMPLES {
                        return Ok(Err(exec_err(format!(
                            "query selects more than {MAX_SAMPLES} samples; narrow the selector or the time range"
                        ))));
                    }
                    let counts = |i: usize| -> Vec<f64> {
                        row.get::<_, Option<String>>(i).ok().flatten().and_then(|j| serde_json::from_str::<Vec<f64>>(&j).ok()).unwrap_or_default()
                    };
                    let (pos, neg) = (counts(8), counts(10));
                    let Some(scale) = row.get::<_, Option<i32>>(3)? else { continue };
                    let count = row.get::<_, Option<i64>>(4)?.unwrap_or(0) as f64;
                    let sum = row.get::<_, Option<f64>>(5)?.unwrap_or(0.0);
                    let zero = row.get::<_, Option<i64>>(6)?.unwrap_or(0) as f64;
                    let Some(hist) = Hist::from_otlp(scale, row.get::<_, Option<f64>>(18)?.unwrap_or(0.0), zero, count, sum, row.get::<_, Option<i32>>(7)?.unwrap_or(0), &pos, row.get::<_, Option<i32>>(9)?.unwrap_or(0), &neg) else {
                        // A scale below Prometheus' smallest schema cannot be represented.
                        continue;
                    };
                    let name: String = row.get(0)?;
                    let sid: String = row.get(1)?;
                    let t: i64 = row.get(2)?;
                    let unit: Option<String> = row.get(17)?;
                    let name = prom_name(&name, unit.as_deref(), Kind::Histogram, suffixes);
                    let raw = by_series.entry((name.clone(), sid)).or_insert_with(|| {
                        let col = |i: usize| row.get::<_, Option<String>>(11 + i).ok().flatten();
                        let mut labels = labels_from_row(col(0).as_deref(), col(1).as_deref(), col(2).as_deref(), col(3).as_deref(), col(4).as_deref(), col(5).as_deref());
                        labels.insert(METRIC_NAME.to_string(), name);
                        Raw { labels, samples: Vec::new(), partials: Vec::new(), hists: Vec::new() }
                    });
                    raw.hists.push((t, Arc::new(hist)));
                }
            }
            let mut series: Vec<Raw> = by_series
                .into_values()
                .filter(|raw| {
                    plan.compiled.matchers.iter().all(|m| {
                        let value = raw.labels.get(&m.label).map(String::as_str).unwrap_or("");
                        m.ok(value)
                    })
                })
                .collect();
            for raw in &mut series {
                raw.samples.sort_by_key(|s| s.0);
                raw.partials.sort_by_key(|p| p.bucket);
                raw.hists.sort_by_key(|s| s.0);
            }
            series.sort_by(|a, b| a.labels.cmp(&b.labels));
            out.insert(plan.key.clone(), series);
        }
        Ok(Ok(out))
    })?;
    fetched
}
