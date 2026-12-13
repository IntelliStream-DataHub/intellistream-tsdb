// SPDX-License-Identifier: AGPL-3.0-only
//! `tsdb.points` unified table with predicate pushdown (`series` + `ts` range)
//! and `INSERT INTO points` DML support.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result as DfResult, exec_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{Distribution, PhysicalExpr};
use datafusion::physical_plan::distribution_requirements::InputDistributionRequirements;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use futures::{StreamExt, stream};

use crate::backend::{BackendError, SeriesMeta, SqlSeriesType, TsdbBackend, TypedValues};
use crate::pushdown::{PointsPushdown, SeriesFilter, classify_points_filter, extract_points_pushdown};
use crate::tables::{
    checked_f64_to_i64, extract_opt_bool, extract_opt_f64, extract_opt_i64, extract_opt_str, extract_ts_ms,
    insert_count_batch, insert_count_schema, single_partition_properties,
};
use crate::types::{points_table_schema, rows_to_points_batch};

/// Unified `points` table across all series:
/// `(series TEXT, ts TIMESTAMP_MS, value DOUBLE, int_value BIGINT, bool_value BOOLEAN, state_value TEXT)`.
#[derive(Debug)]
pub struct PointsTable {
    backend: Arc<dyn TsdbBackend>,
    schema: SchemaRef,
}

impl PointsTable {
    pub fn new(backend: Arc<dyn TsdbBackend>) -> Self {
        Self { backend, schema: points_table_schema() }
    }
}

#[async_trait]
impl TableProvider for PointsTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|f| classify_points_filter(f)).collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let proj: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };
        let projected_schema = Arc::new(self.schema.project(&proj)?);
        let pushdown = extract_points_pushdown(filters);
        let properties = single_partition_properties(Arc::clone(&projected_schema));
        Ok(Arc::new(PointsScanExec {
            backend: Arc::clone(&self.backend),
            projected_schema,
            projection: proj,
            pushdown,
            limit,
            properties,
        }))
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if insert_op != InsertOp::Append {
            return exec_err!("only INSERT INTO (append) is supported for tsdb.points");
        }
        let properties = single_partition_properties(insert_count_schema());
        Ok(Arc::new(PointsInsertExec {
            backend: Arc::clone(&self.backend),
            input,
            properties,
        }))
    }
}

#[derive(Debug)]
struct PointsScanExec {
    backend: Arc<dyn TsdbBackend>,
    projected_schema: SchemaRef,
    projection: Vec<usize>,
    pushdown: PointsPushdown,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for PointsScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PointsScanExec: series={:?}, range=[{}, {}), projection={:?}, limit={:?}",
            self.pushdown.series, self.pushdown.range.start_ms, self.pushdown.range.end_ms, self.projection, self.limit
        )
    }
}

impl ExecutionPlan for PointsScanExec {
    fn name(&self) -> &str {
        "PointsScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, _partition: usize, _context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let backend = Arc::clone(&self.backend);
        let schema = Arc::clone(&self.projected_schema);
        let projection = self.projection.clone();
        let pushdown = self.pushdown.clone();
        let limit = self.limit;

        let s = stream::try_unfold(
            PointsStreamState::Init { backend, projection, pushdown, limit },
            |state| async move {
                match state {
                    PointsStreamState::Done => Ok(None),
                    PointsStreamState::Init { backend, projection, pushdown, limit } => {
                        if pushdown.range.is_empty() || pushdown.series.is_empty() || limit == Some(0) {
                            return Ok(None);
                        }
                        let targets: Vec<SeriesMeta> = match &pushdown.series {
                            SeriesFilter::Any => {
                                let list = backend.list_series_checked().await?;
                                if list.incomplete {
                                    return Err(BackendError::Denied(
                                        "cannot scan all series in `points` under restricted credentials without an explicit `series = '...'` or `series IN (...)` filter".to_owned(),
                                    )
                                    .into());
                                }
                                list.series
                            }
                            SeriesFilter::Exact(names) => {
                                let mut found = Vec::with_capacity(names.len());
                                for name in names {
                                    if let Some(meta) = backend.lookup_series(name).await? {
                                        found.push(meta);
                                    }
                                }
                                found
                            }
                        };
                        if targets.is_empty() {
                            return Ok(None);
                        }
                        let remaining_limit = if pushdown.all_exact { limit } else { None };
                        next_points_batch(backend, projection, pushdown, targets, 0, remaining_limit).await
                    }
                    PointsStreamState::Scanning { backend, projection, pushdown, targets, idx, remaining_limit } => {
                        next_points_batch(backend, projection, pushdown, targets, idx, remaining_limit).await
                    }
                }
            },
        );

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, s)))
    }
}

enum PointsStreamState {
    Init {
        backend: Arc<dyn TsdbBackend>,
        projection: Vec<usize>,
        pushdown: PointsPushdown,
        limit: Option<usize>,
    },
    Scanning {
        backend: Arc<dyn TsdbBackend>,
        projection: Vec<usize>,
        pushdown: PointsPushdown,
        targets: Vec<SeriesMeta>,
        idx: usize,
        remaining_limit: Option<usize>,
    },
    Done,
}

async fn next_points_batch(
    backend: Arc<dyn TsdbBackend>,
    projection: Vec<usize>,
    pushdown: PointsPushdown,
    targets: Vec<SeriesMeta>,
    mut idx: usize,
    mut remaining_limit: Option<usize>,
) -> DfResult<Option<(datafusion::arrow::array::RecordBatch, PointsStreamState)>> {
    while idx < targets.len() {
        if remaining_limit == Some(0) {
            return Ok(None);
        }
        let series = &targets[idx];
        idx += 1;

        let range = pushdown.range.to_query_range(remaining_limit.map(|l| l as u64));
        let rows = backend.query_rows(series, range).await?;
        if rows.is_empty() {
            continue;
        }
        if let Some(rem) = remaining_limit.as_mut() {
            *rem = rem.saturating_sub(rows.len());
        }
        let batch = rows_to_points_batch(backend.as_ref(), series, &rows, Some(&projection)).await?;
        let next_state = if idx < targets.len() && remaining_limit != Some(0) {
            PointsStreamState::Scanning { backend, projection, pushdown, targets, idx, remaining_limit }
        } else {
            PointsStreamState::Done
        };
        return Ok(Some((batch, next_state)));
    }
    Ok(None)
}

#[derive(Debug)]
struct PointsInsertExec {
    backend: Arc<dyn TsdbBackend>,
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for PointsInsertExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PointsInsertExec")
    }
}

impl ExecutionPlan for PointsInsertExec {
    fn name(&self) -> &str {
        "PointsInsertExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::SinglePartition])
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return exec_err!("PointsInsertExec requires exactly 1 child");
        }
        Ok(Arc::new(Self {
            backend: Arc::clone(&self.backend),
            input: Arc::clone(&children[0]),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!("PointsInsertExec only supports single-partition execution (got partition {partition})");
        }
        let backend = Arc::clone(&self.backend);
        let input = Arc::clone(&self.input);
        let ctx = Arc::clone(&context);

        let fut = async move {
            let mut grouped: BTreeMap<String, Vec<PointInsertRow>> = BTreeMap::new();
            let mut total_rows: u64 = 0;

            let n_parts = input.output_partitioning().partition_count().max(1);
            for p in 0..n_parts {
                let mut stream = input.execute(p, Arc::clone(&ctx))?;
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    if batch.num_columns() < 6 {
                        return exec_err!(
                            "PointsInsertExec expected 6 input columns, got {}",
                            batch.num_columns()
                        );
                    }
                    let col_series = batch.column(0);
                    let col_ts = batch.column(1);
                    let col_val = batch.column(2);
                    let col_int = batch.column(3);
                    let col_bool = batch.column(4);
                    let col_state = batch.column(5);

                    for row in 0..batch.num_rows() {
                        let series_name = extract_opt_str(col_series.as_ref(), row)?.ok_or_else(|| {
                            datafusion::common::DataFusionError::Execution(
                                "INSERT `series` must not be NULL".to_owned(),
                            )
                        })?;
                        let ts = extract_ts_ms(col_ts.as_ref(), row)?;
                        let v_f64 = extract_opt_f64(col_val.as_ref(), row)?;
                        let v_i64 = extract_opt_i64(col_int.as_ref(), row)?;
                        let v_bool = extract_opt_bool(col_bool.as_ref(), row)?;
                        let v_state = extract_opt_str(col_state.as_ref(), row)?;
                        grouped
                            .entry(series_name)
                            .or_default()
                            .push((ts, v_f64, v_i64, v_bool, v_state));
                        total_rows += 1;
                    }
                }
            }

            // Phase 1: Look up existing series and validate ALL groups/values BEFORE any durable mutation.
            enum PreparedValues {
                Typed(TypedValues),
                StateNames(Vec<Option<String>>),
            }
            struct PreparedGroup {
                series_name: String,
                existing_meta: Option<SeriesMeta>,
                target_type: SqlSeriesType,
                ts: Vec<i64>,
                values: PreparedValues,
                valid: Option<Vec<bool>>,
            }

            let mut prepared = Vec::with_capacity(grouped.len());
            for (series_name, rows) in grouped {
                let existing_meta = backend.lookup_series(&series_name).await?;
                let target_type = match &existing_meta {
                    Some(m) => m.value_type,
                    None => infer_series_type(&rows),
                };

                let mut ts = Vec::with_capacity(rows.len());
                let mut valid = Vec::with_capacity(rows.len());
                let mut has_null = false;

                let values = match target_type {
                    SqlSeriesType::Float32 => {
                        let mut vals = Vec::with_capacity(rows.len());
                        for (t, vf, vi, vb, vs) in rows {
                            if vb.is_some() || vs.is_some() {
                                return exec_err!(
                                    "cannot insert bool/state value into float32 series '{series_name}'"
                                );
                            }
                            ts.push(t);
                            let v = vf.or_else(|| vi.map(|i| i as f64));
                            match v {
                                Some(x) => { vals.push(x as f32); valid.push(true); }
                                None => { vals.push(0.0); valid.push(false); has_null = true; }
                            }
                        }
                        PreparedValues::Typed(TypedValues::Float32(vals))
                    }
                    SqlSeriesType::Float64 => {
                        let mut vals = Vec::with_capacity(rows.len());
                        for (t, vf, vi, vb, vs) in rows {
                            if vb.is_some() || vs.is_some() {
                                return exec_err!(
                                    "cannot insert bool/state value into float64 series '{series_name}'"
                                );
                            }
                            ts.push(t);
                            let v = vf.or_else(|| vi.map(|i| i as f64));
                            match v {
                                Some(x) => { vals.push(x); valid.push(true); }
                                None => { vals.push(0.0); valid.push(false); has_null = true; }
                            }
                        }
                        PreparedValues::Typed(TypedValues::Float64(vals))
                    }
                    SqlSeriesType::Int64 | SqlSeriesType::Counter => {
                        let mut vals = Vec::with_capacity(rows.len());
                        for (t, vf, vi, vb, vs) in rows {
                            if vb.is_some() || vs.is_some() {
                                return exec_err!(
                                    "cannot insert bool/state value into {target_type} series '{series_name}'"
                                );
                            }
                            ts.push(t);
                            let v = match (vi, vf) {
                                (Some(i), _) => Some(i),
                                (None, Some(f)) => Some(checked_f64_to_i64(f)?),
                                (None, None) => None,
                            };
                            match v {
                                Some(x) => { vals.push(x); valid.push(true); }
                                None => { vals.push(0); valid.push(false); has_null = true; }
                            }
                        }
                        let tv = if target_type == SqlSeriesType::Counter {
                            TypedValues::Counter(vals)
                        } else {
                            TypedValues::Int64(vals)
                        };
                        PreparedValues::Typed(tv)
                    }
                    SqlSeriesType::Bool => {
                        let mut vals = Vec::with_capacity(rows.len());
                        for (t, vf, vi, vb, vs) in rows {
                            if vf.is_some() || vi.is_some() || vs.is_some() {
                                return exec_err!(
                                    "cannot insert numeric/state value into bool series '{series_name}'; use `bool_value`"
                                );
                            }
                            ts.push(t);
                            match vb {
                                Some(x) => { vals.push(x); valid.push(true); }
                                None => { vals.push(false); valid.push(false); has_null = true; }
                            }
                        }
                        PreparedValues::Typed(TypedValues::Bool(vals))
                    }
                    SqlSeriesType::State => {
                        let mut names = Vec::with_capacity(rows.len());
                        for (t, vf, vi, vb, vs) in rows {
                            if vf.is_some() || vi.is_some() || vb.is_some() {
                                return exec_err!(
                                    "cannot insert numeric/bool value into state series '{series_name}'; use `state_value`"
                                );
                            }
                            ts.push(t);
                            if vs.is_none() {
                                has_null = true;
                                valid.push(false);
                            } else {
                                valid.push(true);
                            }
                            names.push(vs);
                        }
                        PreparedValues::StateNames(names)
                    }
                };

                prepared.push(PreparedGroup {
                    series_name,
                    existing_meta,
                    target_type,
                    ts,
                    values,
                    valid: has_null.then_some(valid),
                });
            }

            // Phase 2: All inputs validated; now create missing series and write rows.
            for group in prepared {
                let meta = match group.existing_meta {
                    Some(m) => m,
                    None => backend.ensure_series(&group.series_name, group.target_type).await?,
                };
                match group.values {
                    PreparedValues::Typed(tv) => {
                        backend
                            .insert_rows(&meta, &group.ts, &tv, group.valid.as_deref())
                            .await?;
                    }
                    PreparedValues::StateNames(names) => {
                        let mut codes = Vec::with_capacity(names.len());
                        for opt_name in names {
                            match opt_name {
                                Some(name) => codes.push(backend.ensure_state(meta.id, &name).await?),
                                None => codes.push(0),
                            }
                        }
                        backend
                            .insert_rows(&meta, &group.ts, &TypedValues::State(codes), group.valid.as_deref())
                            .await?;
                    }
                }
            }

            backend.invalidate_cache();
            insert_count_batch(total_rows)
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            insert_count_schema(),
            stream::once(fut),
        )))
    }
}

type PointInsertRow = (i64, Option<f64>, Option<i64>, Option<bool>, Option<String>);

fn infer_series_type(rows: &[PointInsertRow]) -> SqlSeriesType {
    for (_, vf, vi, vb, vs) in rows {
        if vs.is_some() {
            return SqlSeriesType::State;
        }
        if vb.is_some() {
            return SqlSeriesType::Bool;
        }
        if vi.is_some() && vf.is_none() {
            return SqlSeriesType::Int64;
        }
        if vf.is_some() {
            return SqlSeriesType::Float64;
        }
    }
    SqlSeriesType::Float64
}
