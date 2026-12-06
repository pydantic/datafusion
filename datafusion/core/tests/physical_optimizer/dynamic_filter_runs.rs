// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! One physical plan runs twice, with two `TaskContext`s over different data.
//! Each run must see only the dynamic filter values that its own producers
//! published.

use std::sync::Arc;

use arrow::array::{AsArray, Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_catalog::memory::DataSourceExec;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{JoinType, NullEquality};
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_execution::TaskContext;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_physical_expr::expressions::col;
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion_physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::{
    ExecutionPlan, collect, collect_partitioned, execute_stream,
};
use object_store::memory::InMemory;

use super::pushdown_utils::{RunBatches, TestScanBuilder};

const BUILD_KEY: u64 = 1;
const PROBE_KEY: u64 = 2;
const TOPK_KEY: u64 = 3;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]))
}

fn batch(values: &[i32]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int32Array::from(values.to_vec()))])
        .unwrap()
}

fn config() -> ConfigOptions {
    let mut config = ConfigOptions::default();
    config.optimizer.enable_dynamic_filter_pushdown = true;
    config.execution.parquet.pushdown_filters = true;
    config
}

/// A run whose scans read `data`, keyed by [`TestScanBuilder::with_run_data_key`].
fn run(data: Vec<(u64, &[i32])>) -> Arc<TaskContext> {
    let runtime = Arc::new(RuntimeEnv::default());
    runtime.register_object_store(
        ObjectStoreUrl::parse("test://").unwrap().as_ref(),
        Arc::new(InMemory::new()),
    );
    let task_ctx = TaskContext::default()
        .with_session_config(SessionConfig::from(config()))
        .with_runtime(runtime);
    for (key, values) in data {
        task_ctx
            .run_state()
            .get_or_insert_with(key, || RunBatches(vec![batch(values)]));
    }
    Arc::new(task_ctx)
}

/// The dynamic filter that filter pushdown placed in a scan of `plan`.
fn pushed_filter(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn PhysicalExpr> {
    let mut found = None;
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
            && let Some(filter) = config.file_source().filter()
        {
            found = Some(filter);
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    found.expect("a scan received the dynamic filter")
}

/// Evaluates the value of `filter` in the run of `task_ctx` over `values`.
fn filter_in_run(
    filter: &Arc<dyn PhysicalExpr>,
    task_ctx: &TaskContext,
    values: &[i32],
) -> Vec<bool> {
    let ctx = task_ctx.evaluate_ctx();
    let value = filter.snapshot(&ctx).unwrap().unwrap();
    let probe = batch(values);
    let result = value
        .evaluate(&probe, &ctx)
        .unwrap()
        .into_array(probe.num_rows())
        .unwrap();
    result
        .as_boolean()
        .iter()
        .map(|v| v.unwrap_or(false))
        .collect()
}

fn values(batches: &[RecordBatch], column: usize) -> Vec<i32> {
    let mut values: Vec<i32> = batches
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_primitive::<Int32Type>()
                .values()
                .to_vec()
        })
        .collect();
    values.sort_unstable();
    values
}

#[tokio::test]
async fn hash_join_runs_publish_independent_filters() {
    let build = TestScanBuilder::new(schema())
        .with_support(true)
        .with_run_data_key(BUILD_KEY)
        .build();
    let probe = TestScanBuilder::new(schema())
        .with_support(true)
        .with_run_data_key(PROBE_KEY)
        .build();
    let on = vec![(col("a", &schema()).unwrap(), col("a", &schema()).unwrap())];
    // `CollectLeft` keeps its build side in the plan, so this test uses
    // `Partitioned`, whose build side belongs to the run.
    let join = Arc::new(
        HashJoinExec::try_new(
            build,
            probe,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    ) as Arc<dyn ExecutionPlan>;
    let plan = FilterPushdown::new_post_optimization()
        .optimize(join, &config())
        .unwrap();
    let filter = pushed_filter(&plan);

    let probe_values: &[i32] = &[1, 2, 3, 4, 5];
    let run_1 = run(vec![(BUILD_KEY, &[1, 2]), (PROBE_KEY, probe_values)]);
    let run_2 = run(vec![(BUILD_KEY, &[4, 5]), (PROBE_KEY, probe_values)]);
    let (batches_1, batches_2) = tokio::join!(
        collect(Arc::clone(&plan), Arc::clone(&run_1)),
        collect(Arc::clone(&plan), Arc::clone(&run_2)),
    );
    assert_eq!(values(&batches_1.unwrap(), 0), vec![1, 2]);
    assert_eq!(values(&batches_2.unwrap(), 0), vec![4, 5]);

    assert_eq!(
        filter_in_run(&filter, &run_1, probe_values),
        vec![true, true, false, false, false]
    );
    assert_eq!(
        filter_in_run(&filter, &run_2, probe_values),
        vec![false, false, false, true, true]
    );
    // A run that has not executed the plan has no value: the filter is true.
    let run_3 = run(vec![]);
    assert_eq!(filter_in_run(&filter, &run_3, probe_values), vec![true; 5]);
}

#[tokio::test]
async fn topk_runs_publish_independent_filters() {
    let scan = TestScanBuilder::new(schema())
        .with_support(true)
        .with_run_data_key(TOPK_KEY)
        .build();
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(
        col("a", &schema()).unwrap(),
    )])
    .unwrap();
    let sort = Arc::new(SortExec::new(ordering, scan).with_fetch(Some(2)))
        as Arc<dyn ExecutionPlan>;
    let plan = FilterPushdown::new_post_optimization()
        .optimize(sort, &config())
        .unwrap();
    let filter = pushed_filter(&plan);

    let run_1 = run(vec![(TOPK_KEY, &[13, 10, 12, 11])]);
    let run_2 = run(vec![(TOPK_KEY, &[3, 1, 2, 4])]);
    let (batches_1, batches_2) = tokio::join!(
        collect(Arc::clone(&plan), Arc::clone(&run_1)),
        collect(Arc::clone(&plan), Arc::clone(&run_2)),
    );
    assert_eq!(values(&batches_1.unwrap(), 0), vec![10, 11]);
    assert_eq!(values(&batches_2.unwrap(), 0), vec![1, 2]);

    // Each run's threshold is the largest value its own heap kept.
    let probe_values: &[i32] = &[1, 2, 10, 11, 12];
    assert_eq!(
        filter_in_run(&filter, &run_1, probe_values),
        vec![true, true, true, false, false]
    );
    assert_eq!(
        filter_in_run(&filter, &run_2, probe_values),
        vec![true, false, false, false, false]
    );
}

/// A session over two Parquet tables: `small(k)` with keys 1, 2, 3 and
/// `big(k, v)` with keys 1 to 1000 in row groups of 100 rows.
async fn sql_session(dir: &std::path::Path, target_partitions: usize) -> SessionContext {
    let config = SessionConfig::new()
        .with_target_partitions(target_partitions)
        .set_bool("datafusion.execution.parquet.pushdown_filters", true)
        .set_usize("datafusion.execution.parquet.max_row_group_size", 100);
    let ctx = SessionContext::new_with_config(config);
    let small = dir.join("small.parquet");
    let big = dir.join("big.parquet");
    for sql in [
        format!(
            "COPY (SELECT CAST(value AS INT) AS k FROM generate_series(1, 3)) \
             TO '{}' STORED AS PARQUET",
            small.display()
        ),
        format!(
            "COPY (SELECT CAST(value AS INT) AS k, CAST(value AS INT) AS v \
             FROM generate_series(1, 1000)) TO '{}' STORED AS PARQUET",
            big.display()
        ),
    ] {
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    }
    ctx.register_parquet("small", small.to_str().unwrap(), Default::default())
        .await
        .unwrap();
    ctx.register_parquet("big", big.to_str().unwrap(), Default::default())
        .await
        .unwrap();
    ctx
}

const JOIN_SQL: &str = "SELECT big.v FROM small JOIN big ON small.k = big.k";
const TOPK_SQL: &str = "SELECT v FROM big ORDER BY v LIMIT 3";

/// The total `output_rows` of the scans of `table` in `plan`, summed over
/// every run so far.
fn scan_output_rows(plan: &Arc<dyn ExecutionPlan>, table: &str) -> usize {
    let mut rows = 0;
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
            && config
                .file_groups
                .iter()
                .flat_map(|group| group.files())
                .any(|file| file.object_meta.location.as_ref().ends_with(table))
        {
            rows += node.metrics().unwrap().output_rows().unwrap();
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    rows
}

async fn run_with_timeout(
    plan: &Arc<dyn ExecutionPlan>,
    task_ctx: Arc<TaskContext>,
) -> Vec<RecordBatch> {
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        collect(Arc::clone(plan), task_ctx),
    )
    .await
    .expect("the partitions of one run must share its dynamic filter")
    .unwrap()
}

/// Each run of one plan publishes its own hash join filter. The probe scan
/// prunes in every run, and a later run needs no `reset_state`.
#[tokio::test]
async fn sql_hash_join_filter_prunes_in_every_run() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = sql_session(dir.path(), 4).await;
    let plan = ctx
        .sql(JOIN_SQL)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();

    for run in 1..=3 {
        let batches = run_with_timeout(&plan, ctx.task_ctx()).await;
        assert_eq!(values(&batches, 0), vec![1, 2, 3]);
        // The row filter keeps only the 3 matching probe rows of 1000.
        assert_eq!(scan_output_rows(&plan, "big.parquet"), 3 * run);
    }
}

/// Two concurrent runs of one plan, each with its own `TaskContext`.
#[tokio::test]
async fn sql_concurrent_runs_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = sql_session(dir.path(), 4).await;
    for sql in [JOIN_SQL, TOPK_SQL] {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let (run_1, run_2) = tokio::join!(
            run_with_timeout(&plan, ctx.task_ctx()),
            run_with_timeout(&plan, ctx.task_ctx()),
        );
        assert_eq!(values(&run_1, 0), vec![1, 2, 3], "{sql}");
        assert_eq!(values(&run_2, 0), vec![1, 2, 3], "{sql}");
    }
}

/// The TopK filter prunes the scan in every run of one plan.
#[tokio::test]
async fn sql_topk_filter_prunes_in_every_run() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = sql_session(dir.path(), 1).await;
    let plan = ctx
        .sql(TOPK_SQL)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();

    let mut previous = 0;
    for _ in 0..2 {
        let batches = run_with_timeout(&plan, ctx.task_ctx()).await;
        assert_eq!(values(&batches, 0), vec![1, 2, 3]);
        let rows = scan_output_rows(&plan, "big.parquet") - previous;
        assert!(
            rows < 1000,
            "the TopK filter pruned the scan, read {rows} rows"
        );
        previous += rows;
    }
}

/// Every API that runs the partitions of a plan gives them one `TaskContext`,
/// so they share the run's dynamic filter. A run that split its partitions
/// across contexts would wait forever for the build side.
#[tokio::test]
async fn sql_execution_apis_share_one_run() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = sql_session(dir.path(), 4).await;
    let timeout = std::time::Duration::from_secs(30);

    let df = ctx.sql(JOIN_SQL).await.unwrap();
    let batches = tokio::time::timeout(timeout, df.clone().collect())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(values(&batches, 0), vec![1, 2, 3]);
    let partitions = tokio::time::timeout(timeout, df.clone().collect_partitioned())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(values(&partitions.concat(), 0), vec![1, 2, 3]);
    let streams = df.execute_stream_partitioned().await.unwrap();
    let mut batches = vec![];
    for stream in streams {
        let partition: Vec<RecordBatch> =
            tokio::time::timeout(timeout, futures::TryStreamExt::try_collect(stream))
                .await
                .unwrap()
                .unwrap();
        batches.extend(partition);
    }
    assert_eq!(values(&batches, 0), vec![1, 2, 3]);

    let plan = ctx
        .sql(JOIN_SQL)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let partitions = tokio::time::timeout(
        timeout,
        collect_partitioned(Arc::clone(&plan), ctx.task_ctx()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(values(&partitions.concat(), 0), vec![1, 2, 3]);
    // A `TaskContext` is one run, so another execution uses a new one.
    let stream = execute_stream(Arc::clone(&plan), ctx.task_ctx()).unwrap();
    let batches: Vec<RecordBatch> =
        tokio::time::timeout(timeout, futures::TryStreamExt::try_collect(stream))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(values(&batches, 0), vec![1, 2, 3]);
}
