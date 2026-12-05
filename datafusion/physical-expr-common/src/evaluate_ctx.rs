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

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use parking_lot::Mutex;

/// A map of per-execution state, keyed by an entry type and a planner-stable
/// id such as [`PhysicalExpr::expression_id`].
///
/// A plan is immutable and can run many times. State that belongs to one run
/// (for example the current predicate of a dynamic filter) goes here instead of
/// into the plan node. Entries of different types never collide, so several
/// components can key their state by the same id.
///
/// [`PhysicalExpr::expression_id`]: crate::physical_expr::PhysicalExpr::expression_id
pub struct RunState {
    id: u64,
    entries: Mutex<HashMap<(TypeId, u64), Arc<dyn Any + Send + Sync>>>,
}

impl Default for RunState {
    fn default() -> Self {
        Self {
            id: RunStateKey::new().get(),
            entries: Mutex::default(),
        }
    }
}

impl RunState {
    /// Creates an empty `RunState`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a process-wide unique id of this run.
    ///
    /// Code that cannot share the `RunState` itself, such as a library across
    /// the FFI boundary, can use the id to give every call of one run the same
    /// local `RunState`.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Returns the `T` entry for `id`, or `None` if it is missing.
    pub fn get<T: Any + Send + Sync>(&self, id: u64) -> Option<Arc<T>> {
        let entry = self.entries.lock().get(&(TypeId::of::<T>(), id)).cloned()?;
        entry.downcast::<T>().ok()
    }

    /// Returns the `T` entry for `id`. If the entry is missing, `init` creates it.
    pub fn get_or_insert_with<T: Any + Send + Sync>(
        &self,
        id: u64,
        init: impl FnOnce() -> T,
    ) -> Arc<T> {
        let entry = Arc::clone(
            self.entries
                .lock()
                .entry((TypeId::of::<T>(), id))
                .or_insert_with(|| Arc::new(init())),
        );
        entry
            .downcast::<T>()
            .expect("entries are keyed by their type id")
    }
}

/// A process-wide unique key for the per-run state of a plan node.
///
/// A plan node stores the key and keeps it in its copies. Each run then keeps
/// the node's state in its [`RunState`] under [`Self::get`]. Entries of
/// different types never collide, so every node type shares the key space.
///
/// `Debug` omits the value, so the `Debug` output of two equal plans does not
/// depend on when they were created.
///
/// ```
/// # use datafusion_physical_expr_common::evaluate_ctx::RunStateKey;
/// assert_ne!(RunStateKey::new().get(), RunStateKey::new().get());
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct RunStateKey(u64);

impl RunStateKey {
    /// Returns a new key.
    pub fn new() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    /// Returns the key's value.
    pub fn get(&self) -> u64 {
        self.0
    }
}

impl Default for RunStateKey {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for RunStateKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RunStateKey")
    }
}

impl fmt::Debug for RunState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ids: Vec<u64> = self.entries.lock().keys().map(|(_, id)| *id).collect();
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
        let first = state.get_or_insert_with(1, || 7u32);
        let second = state.get_or_insert_with(1, || 9u32);
        assert_eq!((*first, *second), (7, 7));
        assert!(state.get::<String>(1).is_none());
        assert_eq!(*state.get_or_insert_with(1, || "x".to_string()), "x");
        assert_eq!(*state.get::<u32>(1).unwrap(), 7);
    }
}
