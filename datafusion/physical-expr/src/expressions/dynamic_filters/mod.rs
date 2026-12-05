// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`DynamicFilterPhysicalExpr`]: a filter whose value a producer operator
//! publishes during a run.
//!
//! The plan node is only a descriptor (`expression_id`, children and remapped
//! children). The value lives in the [`RunState`] of each run, keyed by the
//! `expression_id`:
//!
//! ```text
//!  plan (shared, immutable)              run A RunState        run B RunState
//!  DynamicFilterPhysicalExpr{id=7} ──┬─> slot 7: a IN (1,2)    slot 7: a IN (9)
//!  copy via with_new_children{id=7} ─┘   (generation, expr,   (generation, expr,
//!                                         complete, watch)     complete, watch)
//! ```
//!
//! A run without a slot for the id sees `true`. A caller that passes an
//! [`EvaluateCtx`] without a [`RunState`] gets an error in debug builds and
//! `true` in release builds.

use datafusion_physical_expr_common::evaluate_ctx::{EvaluateCtx, RunState};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{fmt::Display, hash::Hash, sync::Arc};
use tokio::sync::watch;

use crate::PhysicalExpr;
use arrow::datatypes::{DataType, Schema};
#[cfg(feature = "proto")]
use datafusion_common::internal_datafusion_err;
use datafusion_common::{
    Result, internal_err,
    tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion},
};

use crate::expressions::lit;
use datafusion_expr::ColumnarValue;
use datafusion_expr_common::dyn_eq::DynHash;

mod tracker;
pub use tracker::{DynamicFilterTracker, DynamicFilterTracking};

/// State of a dynamic filter in one run, tracking both updates and completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterState {
    /// Filter is in progress and may receive more updates.
    InProgress { generation: u64 },
    /// Filter is complete and will not receive further updates.
    Complete { generation: u64 },
}

impl FilterState {
    fn generation(&self) -> u64 {
        match self {
            FilterState::InProgress { generation }
            | FilterState::Complete { generation } => *generation,
        }
    }
}

/// A dynamic [`PhysicalExpr`] whose value a producer operator publishes during
/// a run.
///
/// The plan holds only a descriptor. The value of each run lives in the
/// [`RunState`] of the run's [`EvaluateCtx`], so two runs of one plan never see
/// each other's values. See the module documentation for the layout.
///
/// For more background, please also see the [Dynamic Filters: Passing Information Between Operators During Execution for 25x Faster Queries blog]
///
/// [Dynamic Filters: Passing Information Between Operators During Execution for 25x Faster Queries blog]: https://datafusion.apache.org/blog/2025/09/10/dynamic-filters
pub struct DynamicFilterPhysicalExpr {
    /// The children that the producer's expressions refer to. The value of a
    /// run is expressed in terms of these children.
    children: Vec<Arc<dyn PhysicalExpr>>,
    /// The children of this copy, if [`PhysicalExpr::with_new_children`]
    /// replaced them. Reads remap the run value from `children` to these.
    remapped_children: Option<Vec<Arc<dyn PhysicalExpr>>>,
    /// Shared by every copy of this filter. `is_used`, `Hash` and `Eq` use its
    /// pointer identity.
    descriptor: Arc<Descriptor>,
    /// Keys the per-run cache of the remapped value of this copy.
    copy_id: u64,
}

struct Descriptor {
    expression_id: u64,
    /// The value that the most recent run published, for display only.
    ///
    /// `Display` and EXPLAIN ANALYZE have no run context, so they show this
    /// value. Evaluation never reads it: each run reads its own slot.
    last_published: RwLock<Option<Arc<dyn PhysicalExpr>>>,
}

impl std::fmt::Debug for Descriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Descriptor")
            .field("expression_id", &self.expression_id)
            .finish()
    }
}

impl std::fmt::Debug for DynamicFilterPhysicalExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `copy_id` is left out: proto roundtrip tests compare `Debug` output.
        f.debug_struct("DynamicFilterPhysicalExpr")
            .field("children", &self.children)
            .field("remapped_children", &self.remapped_children)
            .field("expression_id", &self.descriptor.expression_id)
            .finish()
    }
}

/// The value of a [`DynamicFilterPhysicalExpr`] in one run, stored in a
/// [`RunState`] under the filter's `expression_id`.
#[derive(Debug)]
struct DynamicFilterSlot {
    value: RwLock<SlotValue>,
    /// Broadcasts updates and completion to waiters and trackers of this run.
    state_watch: watch::Sender<FilterState>,
    /// Remapped value per filter copy (`copy_id`), with the generation it was
    /// computed for. The remap walk can be large (an `InListExpr` clones its
    /// list), and the value changes rarely while `evaluate` runs per batch.
    remapped: RwLock<HashMap<u64, RemappedValue>>,
}

/// A remapped value and the generation it was computed for.
type RemappedValue = (u64, Arc<dyn PhysicalExpr>);

#[derive(Debug, Clone)]
struct SlotValue {
    generation: u64,
    expr: Arc<dyn PhysicalExpr>,
    complete: bool,
}

impl SlotValue {
    fn state(&self) -> FilterState {
        if self.complete {
            FilterState::Complete {
                generation: self.generation,
            }
        } else {
            FilterState::InProgress {
                generation: self.generation,
            }
        }
    }
}

/// The generation of a filter without a published value. It differs from the
/// generation 0 of static expressions.
const INITIAL_GENERATION: u64 = 1;

impl Default for DynamicFilterSlot {
    fn default() -> Self {
        let value = SlotValue {
            generation: INITIAL_GENERATION,
            expr: lit(true),
            complete: false,
        };
        let (state_watch, _) = watch::channel(value.state());
        Self {
            value: RwLock::new(value),
            state_watch,
            remapped: RwLock::new(HashMap::new()),
        }
    }
}

impl Hash for DynamicFilterPhysicalExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.descriptor).hash(state);
        self.children.dyn_hash(state);
        self.remapped_children.dyn_hash(state);
    }
}

impl PartialEq for DynamicFilterPhysicalExpr {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.descriptor, &other.descriptor)
            && self.children == other.children
            && self.remapped_children == other.remapped_children
    }
}

impl Eq for DynamicFilterPhysicalExpr {}

impl Display for DynamicFilterPhysicalExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.render(f, |expr, f| write!(f, "{expr}"))
    }
}

impl DynamicFilterPhysicalExpr {
    /// Create a new [`DynamicFilterPhysicalExpr`] that refers to `children`.
    ///
    /// The producer publishes values with [`Self::update`] during a run. Each
    /// value must only refer to columns among `children`, because DataFusion
    /// uses the children to decide which columns to read or project. Until
    /// the producer publishes a value the filter is `true`.
    ///
    /// To determine the children you can:
    ///
    /// - Use [`collect_columns`] to collect the columns from the expression.
    /// - Use existing information, such as the sort columns in a `SortExec`.
    ///
    /// [`collect_columns`]: crate::utils::collect_columns
    pub fn new(children: Vec<Arc<dyn PhysicalExpr>>) -> Self {
        Self::from_parts(children, None, EXPR_ID_SOURCE.next())
    }

    fn from_parts(
        children: Vec<Arc<dyn PhysicalExpr>>,
        remapped_children: Option<Vec<Arc<dyn PhysicalExpr>>>,
        expression_id: u64,
    ) -> Self {
        Self {
            children,
            remapped_children,
            descriptor: Arc::new(Descriptor {
                expression_id,
                last_published: RwLock::new(None),
            }),
            copy_id: EXPR_ID_SOURCE.next(),
        }
    }

    fn remap_children(
        children: &[Arc<dyn PhysicalExpr>],
        remapped_children: Option<&Vec<Arc<dyn PhysicalExpr>>>,
        expr: Arc<dyn PhysicalExpr>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let Some(remapped_children) = remapped_children else {
            return Ok(expr);
        };
        // Visit parents first: one child may contain another (e.g. sort keys
        // `CASE WHEN b ... END` and `b`), and remapping the inner one first
        // would stop the outer one from matching.
        expr.transform_down(|child| {
            if let Some(pos) = children.iter().position(|c| c.as_ref() == child.as_ref())
            {
                // The replacement already refers to the new input, so do not
                // look for children inside it.
                let new_child = Arc::clone(&remapped_children[pos]);
                Ok(Transformed::new(new_child, true, TreeNodeRecursion::Jump))
            } else {
                Ok(Transformed::no(child))
            }
        })
        .data()
    }

    fn id(&self) -> u64 {
        self.descriptor.expression_id
    }

    /// Returns the run state of `ctx`. Without one, returns an error in debug
    /// builds and `None` in release builds.
    fn run_state<'a>(&self, ctx: &'a EvaluateCtx) -> Result<Option<&'a Arc<RunState>>> {
        match ctx.run_state() {
            Some(run_state) => Ok(Some(run_state)),
            None if cfg!(debug_assertions) => internal_err!(
                "DynamicFilterPhysicalExpr {} was used with an EvaluateCtx that has \
                 no RunState. Pass the EvaluateCtx of the run (TaskContext::evaluate_ctx)",
                self.id()
            ),
            None => Ok(None),
        }
    }

    fn slot(&self, ctx: &EvaluateCtx) -> Result<Option<Arc<DynamicFilterSlot>>> {
        Ok(self
            .run_state(ctx)?
            .and_then(|run_state| run_state.get::<DynamicFilterSlot>(self.id())))
    }

    fn slot_or_insert(
        &self,
        ctx: &EvaluateCtx,
    ) -> Result<Option<Arc<DynamicFilterSlot>>> {
        Ok(self.run_state(ctx)?.map(|run_state| {
            run_state.get_or_insert_with(self.id(), DynamicFilterSlot::default)
        }))
    }

    /// Returns the value of this filter in the run of `ctx`, with children
    /// remapped for this copy. Returns `true` if the run has no value yet.
    ///
    /// The remapped value is cached per run and per copy until the next
    /// [`Self::update`].
    pub fn current(&self, ctx: &EvaluateCtx) -> Result<Arc<dyn PhysicalExpr>> {
        let Some(slot) = self.slot(ctx)? else {
            return Ok(lit(true));
        };
        let (generation, expr) = {
            let value = slot.value.read();
            (value.generation, Arc::clone(&value.expr))
        };
        if self.remapped_children.is_none() {
            return Ok(expr);
        }
        if let Some((cached_generation, cached)) = slot.remapped.read().get(&self.copy_id)
            && *cached_generation == generation
        {
            return Ok(Arc::clone(cached));
        }
        let remapped =
            Self::remap_children(&self.children, self.remapped_children.as_ref(), expr)?;
        // Keep the newest entry: a slow reader that saw an older value must not
        // replace the entry of a newer generation.
        let mut cache = slot.remapped.write();
        let entry = cache
            .entry(self.copy_id)
            .or_insert_with(|| (generation, Arc::clone(&remapped)));
        if entry.0 < generation {
            *entry = (generation, Arc::clone(&remapped));
        }
        Ok(remapped)
    }

    /// Publishes `new_expr` as the value of this filter in the run of `ctx`
    /// and notifies the waiters of that run.
    ///
    /// `new_expr` must only refer to the children passed to [`Self::new`].
    /// Every copy made with [`PhysicalExpr::with_new_children`] sees the value
    /// with its own children. Other runs of the plan do not see it.
    pub fn update(
        &self,
        ctx: &EvaluateCtx,
        new_expr: Arc<dyn PhysicalExpr>,
    ) -> Result<()> {
        let Some(slot) = self.slot_or_insert(ctx)? else {
            return Ok(());
        };
        *self.descriptor.last_published.write() = Some(Arc::clone(&new_expr));
        let mut value = slot.value.write();
        value.generation += 1;
        value.expr = new_expr;
        // Publish while holding the lock so concurrent updates and completion
        // cannot reorder notifications.
        slot.state_watch.send_replace(value.state());
        Ok(())
    }

    /// Returns the value that the most recent run published, with children
    /// remapped for this copy, or `None` if no run published a value.
    ///
    /// This is for display, such as EXPLAIN ANALYZE, which has no run
    /// context. Use [`Self::current`] to read the value of a run.
    pub fn last_published(&self) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        let Some(expr) = self.descriptor.last_published.read().clone() else {
            return Ok(None);
        };
        Self::remap_children(&self.children, self.remapped_children.as_ref(), expr)
            .map(Some)
    }

    /// Replaces every dynamic filter in `expr` with the value that the most
    /// recent run published, or `true` if no run published one.
    ///
    /// This is for display, such as the pruning predicate that EXPLAIN shows.
    /// Use [`snapshot_physical_expr`] with the run's context to evaluate.
    ///
    /// [`snapshot_physical_expr`]: datafusion_physical_expr_common::physical_expr::snapshot_physical_expr
    pub fn snapshot_last_published(
        expr: Arc<dyn PhysicalExpr>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        expr.transform_up(|e| match e.downcast_ref::<Self>() {
            Some(filter) => Ok(Transformed::yes(
                filter.last_published()?.unwrap_or_else(|| lit(true)),
            )),
            None => Ok(Transformed::no(e)),
        })
        .data()
    }

    fn render(
        &self,
        f: &mut std::fmt::Formatter<'_>,
        render_expr: impl FnOnce(
            Arc<dyn PhysicalExpr>,
            &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result,
    ) -> std::fmt::Result {
        write!(f, "DynamicFilter [ ")?;
        match self.last_published().map_err(|_| std::fmt::Error)? {
            Some(expr) => render_expr(expr, f)?,
            None => write!(f, "empty")?,
        }
        write!(f, " ]")
    }

    /// Marks this filter complete in the run of `ctx` and notifies the waiters
    /// of that run.
    pub fn mark_complete(&self, ctx: &EvaluateCtx) -> Result<()> {
        let Some(slot) = self.slot_or_insert(ctx)? else {
            return Ok(());
        };
        let mut value = slot.value.write();
        value.complete = true;
        slot.state_watch.send_replace(value.state());
        Ok(())
    }

    /// Returns `true` if the producer marked this filter complete in the run
    /// of `ctx`. A complete filter never changes again in that run.
    pub fn is_complete(&self, ctx: &EvaluateCtx) -> Result<bool> {
        Ok(self
            .slot(ctx)?
            .is_some_and(|slot| slot.value.read().complete))
    }

    /// Waits until [`Self::update`] increases the generation in the run of
    /// `ctx`. It does not guarantee that the filter is complete.
    ///
    /// A producer may never update the filter if it has no consumers. Then
    /// this method waits forever. Returns at once if `ctx` has no run state.
    pub async fn wait_update(&self, ctx: &EvaluateCtx) -> Result<()> {
        let Some(slot) = self.slot_or_insert(ctx)? else {
            return Ok(());
        };
        let mut rx = slot.state_watch.subscribe();
        let current_generation = rx.borrow_and_update().generation();
        let _ = rx
            .wait_for(|state| state.generation() > current_generation)
            .await;
        Ok(())
    }

    /// Waits until the producer marks this filter complete in the run of
    /// `ctx`. Returns at once if it is already complete.
    ///
    /// A producer may never complete the filter if it has no consumers. Then
    /// this method waits forever. Returns at once if `ctx` has no run state.
    pub async fn wait_complete(&self, ctx: &EvaluateCtx) -> Result<()> {
        let Some(slot) = self.slot_or_insert(ctx)? else {
            return Ok(());
        };
        let mut rx = slot.state_watch.subscribe();
        let _ = rx
            .wait_for(|state| matches!(state, FilterState::Complete { .. }))
            .await;
        Ok(())
    }

    /// Subscribes to the updates of this filter in the run of `ctx`.
    ///
    /// Returns `None` if the filter is already complete in that run, or if
    /// `ctx` has no run state in a release build.
    pub(crate) fn subscribe(
        &self,
        ctx: &EvaluateCtx,
    ) -> Result<Option<DynamicFilterSubscription>> {
        let Some(slot) = self.slot_or_insert(ctx)? else {
            return Ok(None);
        };
        let mut receiver = slot.state_watch.subscribe();
        // Only report updates that happen after the subscription.
        let state = *receiver.borrow_and_update();
        if matches!(state, FilterState::Complete { .. }) {
            return Ok(None);
        }
        Ok(Some(DynamicFilterSubscription {
            receiver,
            last_generation: state.generation(),
            _slot: slot,
        }))
    }

    /// Check if this dynamic filter is being actively used by any consumers.
    ///
    /// Returns `true` if there are references beyond the producer (e.g., the HashJoinExec
    /// that created the filter). This is useful to avoid computing expensive filter
    /// expressions when no consumer will actually use them.
    ///
    /// # Implementation Details
    ///
    /// We check both Arc counts to handle two cases:
    /// - Transformed filters (via `with_new_children`) share the descriptor Arc (descriptor count > 1)
    /// - Direct clones (via `Arc::clone`) increment the outer count (outer count > 1)
    #[deprecated(
        since = "55.0.0",
        note = "Traverse ExecutionPlan::apply_expressions and compare PhysicalExpr::expression_id instead"
    )]
    pub fn is_used(self: &Arc<Self>) -> bool {
        Arc::strong_count(self) > 1 || Arc::strong_count(&self.descriptor) > 1
    }
}

impl PhysicalExpr for DynamicFilterPhysicalExpr {
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.remapped_children
            .as_ref()
            .unwrap_or(&self.children)
            .iter()
            .collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self {
            children: self.children.clone(),
            remapped_children: Some(children),
            descriptor: Arc::clone(&self.descriptor),
            copy_id: EXPR_ID_SOURCE.next(),
        }))
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        // The plan cannot know the values that the runs will publish.
        Ok(true)
    }

    fn evaluate(
        &self,
        batch: &arrow::record_batch::RecordBatch,
        ctx: &EvaluateCtx,
    ) -> Result<ColumnarValue> {
        self.current(ctx)?.evaluate(batch, ctx)
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.render(f, |expr, f| expr.fmt_sql(f))
    }

    fn snapshot(&self, ctx: &EvaluateCtx) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        Ok(Some(self.current(ctx)?))
    }

    fn snapshot_generation(&self, ctx: &EvaluateCtx) -> u64 {
        match ctx.run_state() {
            Some(run_state) => run_state
                .get::<DynamicFilterSlot>(self.id())
                .map_or(INITIAL_GENERATION, |slot| slot.value.read().generation),
            None => INITIAL_GENERATION,
        }
    }

    fn expression_id(&self) -> Option<u64> {
        Some(self.id())
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalExprNode>> {
        use datafusion_proto_models::protobuf;
        use datafusion_proto_models::protobuf::physical_expr_node::ExprType;

        let children = self
            .children
            .iter()
            .map(|c| ctx.encode_child(c))
            .collect::<Result<Vec<_>>>()?;
        let remapped_children = match &self.remapped_children {
            Some(remapped) => remapped
                .iter()
                .map(|c| ctx.encode_child(c))
                .collect::<Result<Vec<_>>>()?,
            None => vec![],
        };

        Ok(Some(protobuf::PhysicalExprNode {
            expr_id: Some(self.id()),
            expr_type: Some(ExprType::DynamicFilter(
                protobuf::PhysicalDynamicFilterNode {
                    children,
                    remapped_children,
                },
            )),
        }))
    }
}

#[cfg(feature = "proto")]
impl DynamicFilterPhysicalExpr {
    /// Reconstruct a [`DynamicFilterPhysicalExpr`] from a proto node.
    ///
    /// The node holds only the descriptor. The decoded filter keeps the
    /// `expression_id`, so a run on the decoding side reads and writes the
    /// slot of that id in its own [`RunState`].
    pub fn try_from_proto(
        proto: &datafusion_proto_models::protobuf::PhysicalExprNode,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        use datafusion_proto_models::protobuf;
        use datafusion_proto_models::protobuf::physical_expr_node::ExprType;

        let protobuf::PhysicalExprNode { expr_id, expr_type } = proto;
        let ExprType::DynamicFilter(df) = expr_type.as_ref().ok_or_else(|| {
            internal_datafusion_err!("Missing expr_type in PhysicalExprNode")
        })?
        else {
            return Err(internal_datafusion_err!("Expected DynamicFilter expr_type"));
        };
        let protobuf::PhysicalDynamicFilterNode {
            children,
            remapped_children,
        } = df;

        let children = children
            .iter()
            .map(|c| ctx.decode(c))
            .collect::<Result<Vec<_>>>()?;
        // An empty list means the children were not remapped.
        let remapped_children = if remapped_children.is_empty() {
            None
        } else {
            Some(
                remapped_children
                    .iter()
                    .map(|c| ctx.decode(c))
                    .collect::<Result<Vec<_>>>()?,
            )
        };
        let expression_id = expr_id.ok_or_else(|| {
            internal_datafusion_err!(
                "Missing expr_id in PhysicalExprNode for DynamicFilter"
            )
        })?;

        Ok(Arc::new(Self::from_parts(
            children,
            remapped_children,
            expression_id,
        )))
    }
}

/// The result of polling a [`DynamicFilterSubscription`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DynamicFilterChange {
    /// The filter's expression advanced since the previous observation.
    pub(crate) changed: bool,
    /// The filter has been marked complete; it will never change again and the
    /// subscription can be dropped.
    pub(crate) complete: bool,
}

/// A cheap, synchronous handle for observing the updates of a single
/// [`DynamicFilterPhysicalExpr`] in one run.
///
/// Obtained via [`DynamicFilterPhysicalExpr::subscribe`]. Steady-state polling
/// via [`Self::observe`] is a single atomic load (the underlying
/// [`tokio::sync::watch`] version counter).
#[derive(Debug)]
pub(crate) struct DynamicFilterSubscription {
    receiver: watch::Receiver<FilterState>,
    /// Last generation reported as seen. It distinguishes a real update from a
    /// bare [`DynamicFilterPhysicalExpr::mark_complete`], which re-broadcasts
    /// the current generation.
    last_generation: u64,
    /// Keeps the watch sender alive.
    _slot: Arc<DynamicFilterSlot>,
}

impl DynamicFilterSubscription {
    /// Observe the latest state of the filter.
    ///
    /// Reports whether the filter's expression advanced since the previous call
    /// and whether it has since been marked complete.
    pub(crate) fn observe(&mut self) -> DynamicFilterChange {
        match self.receiver.has_changed() {
            Ok(true) => {
                let state = *self.receiver.borrow_and_update();
                let changed = state.generation() > self.last_generation;
                if changed {
                    self.last_generation = state.generation();
                }
                DynamicFilterChange {
                    changed,
                    complete: matches!(state, FilterState::Complete { .. }),
                }
            }
            // The subscription holds the slot, so the sender cannot be dropped.
            Ok(false) | Err(_) => DynamicFilterChange {
                changed: false,
                complete: false,
            },
        }
    }
}

/// An atomic counter used to generate monotonic u64 ids.
struct ExpressionIdAtomicCounter {
    inner: AtomicU64,
}

impl ExpressionIdAtomicCounter {
    const fn new() -> Self {
        Self {
            inner: AtomicU64::new(0),
        }
    }

    fn next(&self) -> u64 {
        self.inner.fetch_add(1, Ordering::Relaxed)
    }
}

/// Process-wide source of `expression_id`s and copy ids for
/// [`DynamicFilterPhysicalExpr`].
static EXPR_ID_SOURCE: ExpressionIdAtomicCounter = ExpressionIdAtomicCounter::new();

#[cfg(test)]
mod test {
    use crate::expressions::{BinaryExpr, col, lit};
    use arrow::{
        array::{AsArray, Int32Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };
    use datafusion_expr::Operator;

    use super::*;

    fn run_ctx() -> EvaluateCtx {
        EvaluateCtx::new().with_run_state(Arc::new(RunState::new()))
    }

    fn schema_ab() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]))
    }

    fn gt(expr: &Arc<dyn PhysicalExpr>, v: i32) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(Arc::clone(expr), Operator::Gt, lit(v)))
    }

    fn eval_bools(
        expr: &Arc<dyn PhysicalExpr>,
        batch: &RecordBatch,
        ctx: &EvaluateCtx,
    ) -> Vec<Option<bool>> {
        let array = expr
            .evaluate(batch, ctx)
            .unwrap()
            .into_array(batch.num_rows())
            .unwrap();
        array.as_boolean().iter().collect()
    }

    fn batch_ab(schema: &Arc<Schema>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![30, 20, 10])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_runs_are_independent() {
        let schema = schema_ab();
        let a = col("a", &schema).unwrap();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![Arc::clone(&a)]));
        let copy = Arc::clone(&filter)
            .with_new_children(vec![Arc::clone(&a)])
            .unwrap();
        let (run_1, run_2) = (run_ctx(), run_ctx());
        filter.update(&run_1, gt(&a, 1)).unwrap();
        filter.update(&run_2, gt(&a, 2)).unwrap();

        let batch = batch_ab(&schema);
        assert_eq!(
            eval_bools(&copy, &batch, &run_1),
            vec![Some(false), Some(true), Some(true)]
        );
        assert_eq!(
            eval_bools(&copy, &batch, &run_2),
            vec![Some(false), Some(false), Some(true)]
        );
        assert_eq!(filter.current(&run_1).unwrap().to_string(), "a@0 > 1");
        assert_eq!(filter.current(&run_2).unwrap().to_string(), "a@0 > 2");
        // Display shows the value that the most recent run published.
        assert_eq!(filter.to_string(), "DynamicFilter [ a@0 > 2 ]");
        assert_eq!(
            DynamicFilterPhysicalExpr::new(vec![]).to_string(),
            "DynamicFilter [ empty ]"
        );
    }

    #[test]
    fn test_missing_slot_is_true() {
        let schema = schema_ab();
        let a = col("a", &schema).unwrap();
        let filter: Arc<dyn PhysicalExpr> =
            Arc::new(DynamicFilterPhysicalExpr::new(vec![a]));
        let ctx = run_ctx();
        assert_eq!(
            eval_bools(&filter, &batch_ab(&schema), &ctx),
            vec![Some(true); 3]
        );
        assert_eq!(filter.snapshot(&ctx).unwrap().unwrap().to_string(), "true");
        assert_eq!(filter.snapshot_generation(&ctx), INITIAL_GENERATION);
    }

    #[test]
    fn test_empty_ctx() {
        let schema = schema_ab();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![
            col("a", &schema).unwrap(),
        ]));
        let result = filter.evaluate(&batch_ab(&schema), EvaluateCtx::empty());
        if cfg!(debug_assertions) {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("no RunState"), "{err}");
            assert!(filter.update(EvaluateCtx::empty(), lit(false)).is_err());
        } else {
            let array = result.unwrap().into_array(3).unwrap();
            assert_eq!(array.as_boolean().true_count(), 3);
        }
    }

    #[test]
    fn test_remap_children_per_copy() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
            Field::new("d", DataType::Int32, false),
        ]));
        let [col_a, col_b, col_c, col_d] =
            ["a", "b", "c", "d"].map(|name| col(name, &schema).unwrap());
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![
            Arc::clone(&col_a),
            Arc::clone(&col_b),
        ]));
        let remapped_1 = Arc::clone(&filter)
            .with_new_children(vec![Arc::clone(&col_b), Arc::clone(&col_c)])
            .unwrap();
        let remapped_2 = Arc::clone(&filter)
            .with_new_children(vec![Arc::clone(&col_b), Arc::clone(&col_d)])
            .unwrap();
        let ctx = run_ctx();
        filter
            .update(
                &ctx,
                Arc::new(BinaryExpr::new(col_a, Operator::Plus, col_b)),
            )
            .unwrap();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
                Arc::new(Int32Array::from(vec![100, 200, 300])),
                Arc::new(Int32Array::from(vec![1000, 2000, 3000])),
            ],
        )
        .unwrap();
        let eval = |expr: &Arc<dyn PhysicalExpr>| -> Vec<i32> {
            let array = expr.evaluate(&batch, &ctx).unwrap().into_array(3).unwrap();
            array
                .as_primitive::<arrow::datatypes::Int32Type>()
                .values()
                .to_vec()
        };
        assert_eq!(eval(&remapped_1), vec![110, 220, 330]);
        assert_eq!(eval(&remapped_2), vec![1010, 2020, 3030]);
    }

    #[test]
    fn test_remap_cache_hits_and_invalidates() {
        let schema = schema_ab();
        let a = col("a", &schema).unwrap();
        let b = col("b", &schema).unwrap();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![Arc::clone(&a)]));
        let copy = Arc::clone(&filter)
            .with_new_children(vec![Arc::clone(&b)])
            .unwrap();
        let copy = copy.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        let ctx = run_ctx();
        filter.update(&ctx, gt(&a, 1)).unwrap();

        let first = copy.current(&ctx).unwrap();
        let second = copy.current(&ctx).unwrap();
        assert!(
            Arc::ptr_eq(&first, &second),
            "same generation hits the cache"
        );
        assert_eq!(first.to_string(), "b@1 > 1");

        filter.update(&ctx, gt(&a, 5)).unwrap();
        assert_eq!(copy.current(&ctx).unwrap().to_string(), "b@1 > 5");
        // A second run does not see the cached value of the first.
        assert_eq!(copy.current(&run_ctx()).unwrap().to_string(), "true");
    }

    #[test]
    fn test_snapshot_generation_counts_updates() {
        let filter = DynamicFilterPhysicalExpr::new(vec![]);
        let ctx = run_ctx();
        assert_eq!(filter.snapshot_generation(&ctx), 1);
        filter.update(&ctx, lit(false)).unwrap();
        assert_eq!(filter.snapshot_generation(&ctx), 2);
        assert_eq!(filter.snapshot_generation(&run_ctx()), 1);
    }

    #[tokio::test]
    async fn test_wait_complete_is_per_run() {
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![]));
        let (run_1, run_2) = (run_ctx(), run_ctx());
        filter.mark_complete(&run_1).unwrap();
        filter.wait_complete(&run_1).await.unwrap();
        assert!(filter.is_complete(&run_1).unwrap());
        assert!(!filter.is_complete(&run_2).unwrap());

        let pending = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            filter.wait_complete(&run_2),
        )
        .await;
        assert!(pending.is_err(), "run 2 is not complete");
        let (waited, ()) = tokio::join!(filter.wait_complete(&run_2), async {
            tokio::task::yield_now().await;
            filter.update(&run_2, lit(false)).unwrap();
            filter.mark_complete(&run_2).unwrap();
        });
        waited.unwrap();
    }

    #[tokio::test]
    async fn test_wait_update() {
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![]));
        let ctx = run_ctx();
        let (waited, ()) = tokio::join!(filter.wait_update(&ctx), async {
            tokio::task::yield_now().await;
            filter.update(&ctx, lit(false)).unwrap();
        });
        waited.unwrap();
    }

    #[test]
    fn test_with_new_children_keeps_expression_id() {
        let schema = schema_ab();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![
            col("a", &schema).unwrap(),
        ]));
        let copy = Arc::clone(&filter)
            .with_new_children(vec![col("b", &schema).unwrap()])
            .unwrap();
        assert_eq!(filter.expression_id(), copy.expression_id());
        let other = DynamicFilterPhysicalExpr::new(vec![]);
        assert_ne!(filter.expression_id(), other.expression_id());
    }

    #[test]
    #[expect(
        deprecated,
        reason = "covers the deprecated API during its retention period"
    )]
    fn test_is_used() {
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![]));
        assert!(!filter.is_used());
        let clone = Arc::clone(&filter);
        assert!(filter.is_used());
        drop(clone);
        let copy = Arc::clone(&filter).with_new_children(vec![]).unwrap();
        assert!(filter.is_used());
        drop(copy);
        assert!(!filter.is_used());
    }

    #[test]
    fn test_identity_based_equality() {
        let a = DynamicFilterPhysicalExpr::new(vec![]);
        let b = DynamicFilterPhysicalExpr::new(vec![]);
        assert_ne!(a, b);
        let a = Arc::new(a);
        let copy = Arc::clone(&a).with_new_children(vec![]).unwrap();
        let copy = copy.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
        // Same descriptor, but the copy has remapped (empty) children.
        assert_ne!(a.as_ref(), copy);
        assert_eq!(copy, copy);
    }

    #[test]
    fn test_data_type_is_boolean() {
        let schema = schema_ab();
        let filter = DynamicFilterPhysicalExpr::new(vec![]);
        assert_eq!(filter.data_type(&schema).unwrap(), DataType::Boolean);
        assert!(filter.nullable(&schema).unwrap());
    }
}
