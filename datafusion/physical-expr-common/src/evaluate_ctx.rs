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

use datafusion_common::{Result, internal_err};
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
/// A context is either for planning, where no execution exists (for example
/// constant folding), or for one run of a plan, with that run's [`RunState`].
/// The fields are private so that new fields do not break callers. Composite
/// expressions pass the same `EvaluateCtx` to their children.
///
/// ```
/// # use std::sync::Arc;
/// # use datafusion_physical_expr_common::evaluate_ctx::{EvaluateCtx, RunState};
/// // Callers without an execution, such as constant folding, use planning mode.
/// assert!(EvaluateCtx::planning().run_state().is_err());
///
/// // Operators use the context of their run (`TaskContext::evaluate_ctx`).
/// let ctx = EvaluateCtx::for_run(Arc::new(RunState::new()));
/// assert!(ctx.run_state().is_ok());
/// ```
///
/// [`PhysicalExpr::evaluate`]: crate::physical_expr::PhysicalExpr::evaluate
/// [`PhysicalExpr::evaluate_selection`]: crate::physical_expr::PhysicalExpr::evaluate_selection
#[derive(Debug, Clone)]
pub struct EvaluateCtx {
    mode: Mode,
}

#[derive(Debug, Clone)]
enum Mode {
    Planning,
    Run(Arc<RunState>),
}

static PLANNING: EvaluateCtx = EvaluateCtx {
    mode: Mode::Planning,
};

impl EvaluateCtx {
    /// Returns the shared context for evaluation outside of any run, such as
    /// constant folding while planning.
    pub fn planning() -> &'static EvaluateCtx {
        &PLANNING
    }

    /// Returns a context for the run that owns `run_state`.
    pub fn for_run(run_state: Arc<RunState>) -> Self {
        Self {
            mode: Mode::Run(run_state),
        }
    }

    /// Returns the [`RunState`] of the run.
    ///
    /// Returns an error in planning mode: an expression that needs per-run
    /// state cannot be evaluated outside of a run.
    pub fn run_state(&self) -> Result<&Arc<RunState>> {
        match &self.mode {
            Mode::Run(run_state) => Ok(run_state),
            Mode::Planning => internal_err!(
                "This expression needs the state of a run, but was evaluated \
                 with EvaluateCtx::planning(). Pass the context of the run \
                 (TaskContext::evaluate_ctx)"
            ),
        }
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
