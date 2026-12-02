// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! [`EvaluateCtx`] and [`RunState`]: per-execution state that
//! [`PhysicalExpr::evaluate`] can read.
//!
//! `RunState` lives here, not in `datafusion-execution`, because
//! `datafusion-execution` depends on this crate. `TaskContext` owns an
//! `Arc<RunState>` and builds an `EvaluateCtx` from it.
//!
//! [`PhysicalExpr::evaluate`]: crate::physical_expr::PhysicalExpr::evaluate

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use parking_lot::Mutex;

/// A map of per-execution state, keyed by a planner-stable id such as
/// [`PhysicalExpr::expression_id`].
///
/// A plan is immutable and can run many times. State that belongs to one run
/// (for example the current predicate of a dynamic filter) goes here instead of
/// into the plan node.
///
/// [`PhysicalExpr::expression_id`]: crate::physical_expr::PhysicalExpr::expression_id
#[derive(Default)]
pub struct RunState {
    entries: Mutex<HashMap<u64, Arc<dyn Any + Send + Sync>>>,
}

impl RunState {
    /// Creates an empty `RunState`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the entry for `id`, or `None` if the entry is missing or is not a `T`.
    pub fn get<T: Any + Send + Sync>(&self, id: u64) -> Option<Arc<T>> {
        let entry = self.entries.lock().get(&id).cloned()?;
        entry.downcast::<T>().ok()
    }

    /// Returns the entry for `id`. If the entry is missing, `init` creates it.
    ///
    /// Returns `None` if an entry for `id` exists with a type other than `T`.
    pub fn get_or_insert_with<T: Any + Send + Sync>(
        &self,
        id: u64,
        init: impl FnOnce() -> T,
    ) -> Option<Arc<T>> {
        let entry = Arc::clone(
            self.entries
                .lock()
                .entry(id)
                .or_insert_with(|| Arc::new(init())),
        );
        entry.downcast::<T>().ok()
    }
}

impl fmt::Debug for RunState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ids: Vec<u64> = self.entries.lock().keys().copied().collect();
        ids.sort_unstable();
        f.debug_struct("RunState").field("ids", &ids).finish()
    }
}

/// Context passed to [`PhysicalExpr::evaluate`] and
/// [`PhysicalExpr::evaluate_selection`].
///
/// The fields are private so that new fields do not break callers. Composite
/// expressions pass the same `EvaluateCtx` to their children.
///
/// ```
/// # use std::sync::Arc;
/// # use datafusion_physical_expr_common::evaluate_ctx::{EvaluateCtx, RunState};
/// // Callers without an execution context use the shared empty context.
/// assert!(EvaluateCtx::empty().run_state().is_none());
///
/// // Operators build a context from the run state of their `TaskContext`.
/// let ctx = EvaluateCtx::new().with_run_state(Arc::new(RunState::new()));
/// assert!(ctx.run_state().is_some());
/// ```
///
/// [`PhysicalExpr::evaluate`]: crate::physical_expr::PhysicalExpr::evaluate
/// [`PhysicalExpr::evaluate_selection`]: crate::physical_expr::PhysicalExpr::evaluate_selection
#[derive(Debug, Clone, Default)]
pub struct EvaluateCtx {
    run_state: Option<Arc<RunState>>,
}

static EMPTY: EvaluateCtx = EvaluateCtx { run_state: None };

impl EvaluateCtx {
    /// Creates a context with no run state.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a shared context with no run state, for tests and for callers
    /// that evaluate outside of an execution (for example constant folding).
    pub fn empty() -> &'static EvaluateCtx {
        &EMPTY
    }

    /// Sets the per-execution [`RunState`].
    pub fn with_run_state(mut self, run_state: Arc<RunState>) -> Self {
        self.run_state = Some(run_state);
        self
    }

    /// Returns the per-execution [`RunState`], if the caller provided one.
    pub fn run_state(&self) -> Option<&Arc<RunState>> {
        self.run_state.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_state_get_or_insert() {
        let state = RunState::new();
        assert!(state.get::<u32>(1).is_none());
        let first = state.get_or_insert_with(1, || 7u32).unwrap();
        let second = state.get_or_insert_with(1, || 9u32).unwrap();
        assert_eq!((*first, *second), (7, 7));
        assert!(state.get::<String>(1).is_none());
        assert!(state.get_or_insert_with(1, String::new).is_none());
    }
}
