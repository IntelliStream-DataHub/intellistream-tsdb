// SPDX-License-Identifier: AGPL-3.0-only
//! `tsdb.series` metadata table: `(name TEXT, type TEXT, volume INT, retention_ms BIGINT)`.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int32Builder, Int64Builder, RecordBatch, StringBuilder};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::Result as DfResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::stream;

use crate::backend::{BackendError, TsdbBackend};
use crate::tables::single_partition_properties;
use crate::types::series_table_schema;

/// Metadata table listing all visible tsdb series.
#[derive(Debug)]
pub struct SeriesTable {
    backend: Arc<dyn TsdbBackend>,
    schema: SchemaRef,
}

impl SeriesTable {
    pub fn new(backend: Arc<dyn TsdbBackend>) -> Self {
        Self { backend, schema: series_table_schema() }
    }
}

#[async_trait]
impl TableProvider for SeriesTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let proj: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };
        let projected_schema = Arc::new(self.schema.project(&proj)?);
        let properties = single_partition_properties(Arc::clone(&projected_schema));
        Ok(Arc::new(SeriesScanExec {
            backend: Arc::clone(&self.backend),
            projected_schema,
            projection: proj,
            limit,
            properties,
        }))
    }
}

#[derive(Debug)]
struct SeriesScanExec {
    backend: Arc<dyn TsdbBackend>,
    projected_schema: SchemaRef,
    projection: Vec<usize>,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for SeriesScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SeriesScanExec: projection={:?}, limit={:?}", self.projection, self.limit)
    }
}

impl ExecutionPlan for SeriesScanExec {
    fn name(&self) -> &str {
        "SeriesScanExec"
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
        let proj = self.projection.clone();
        let limit = self.limit;

        let fut = async move {
            let list = backend.list_series_checked().await?;
            if list.incomplete {
                return Err(BackendError::Denied(
                    "cannot enumerate all series in `tsdb.series` under restricted credentials without protocol 16 SERIES_LIST".to_owned(),
                )
                .into());
            }
            let mut series = list.series;
            if let Some(lim) = limit {
                series.truncate(lim);
            }
            let n = series.len();
            if proj.is_empty() {
                return Ok(RecordBatch::try_new_with_options(
                    schema,
                    vec![],
                    &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(n)),
                )?);
            }
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj.len());
            for &idx in &proj {
                match idx {
                    0 => {
                        let mut b = StringBuilder::with_capacity(n, n * 16);
                        for s in &series {
                            b.append_value(&s.name);
                        }
                        cols.push(Arc::new(b.finish()));
                    }
                    1 => {
                        let mut b = StringBuilder::with_capacity(n, n * 8);
                        for s in &series {
                            b.append_value(s.value_type.as_str());
                        }
                        cols.push(Arc::new(b.finish()));
                    }
                    2 => {
                        let mut b = Int32Builder::with_capacity(n);
                        for s in &series {
                            b.append_value(s.volume);
                        }
                        cols.push(Arc::new(b.finish()));
                    }
                    3 => {
                        let mut b = Int64Builder::with_capacity(n);
                        for s in &series {
                            b.append_value(s.retention_ms);
                        }
                        cols.push(Arc::new(b.finish()));
                    }
                    other => {
                        return Err(datafusion::common::DataFusionError::Plan(format!(
                            "invalid series projection index {other}"
                        )));
                    }
                }
            }
            Ok(RecordBatch::try_new(schema, cols)?)
        };

        let s = stream::once(fut);
        Ok(Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&self.projected_schema), s)))
    }
}
