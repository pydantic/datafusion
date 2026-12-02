// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Per-execution context passed to [`PhysicalExpr::evaluate_with_context`].
//!
//! # Crate layering
//!
//! `datafusion-execution` depends on this crate, so [`EvaluateCtx`] cannot
//! hold a `TaskContext`. Instead, this crate defines [`RunState`], and
//! `TaskContext` owns one and builds an [`EvaluateCtx`] from it with
//! `TaskContext::evaluate_ctx`.
//!
//! # Ambient context
//!
//! A composite [`PhysicalExpr`] that does not override
//! [`PhysicalExpr::evaluate_with_context`] calls its children with plain
//! [`PhysicalExpr::evaluate`], which drops the context. To keep such
//! third-party composites working, the default
//! [`PhysicalExpr::evaluate_with_context`] installs the context in a
//! thread-local slot for the duration of the call. An expression that needs
//! the context reads it back with [`EvaluateCtx::current`] inside its
//! `evaluate`.
//!
//! ```text
//! operator ──evaluate_with_context(ctx)──▶ ThirdPartyComposite (default impl)
//!                                            │ enter(ctx): set thread-local
//!                                            ▼
//!                                          ThirdPartyComposite::evaluate
//!                                            │ child.evaluate(batch)   (ctx dropped)
//!                                            ▼
//!                                          ContextAwareExpr::evaluate
//!                                            │ EvaluateCtx::current()  (ctx recovered)
//!                                            ▼
//!                                          evaluate_with_context(ctx)
//! ```
//!
//! The ambient slot does not cross threads, `async` suspension points or FFI
//! boundaries. Built-in composites override
//! [`PhysicalExpr::evaluate_with_context`] and forward the context
//! explicitly, so they never depend on the slot.
//!
//! [`PhysicalExpr`]: crate::physical_expr::PhysicalExpr
//! [`PhysicalExpr::evaluate`]: crate::physical_expr::PhysicalExpr::evaluate
//! [`PhysicalExpr::evaluate_with_context`]: crate::physical_expr::PhysicalExpr::evaluate_with_context

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, Mutex};

use datafusion_common::{Result, internal_datafusion_err, internal_err};

/// Mutable state for one execution of a physical plan.
///
/// The map key is a planner-stable identifier, for example
/// [`PhysicalExpr::expression_id`]. Copies of an expression made by
/// `with_new_children` keep their identifier, so all copies share one slot.
///
/// A new [`RunState`] starts empty. Executing the same plan twice with two
/// `TaskContext`s gives each run its own state.
///
/// [`PhysicalExpr::expression_id`]: crate::physical_expr::PhysicalExpr::expression_id
#[derive(Default)]
pub struct RunState {
    slots: Mutex<HashMap<u64, Arc<dyn Any + Send + Sync>>>,
}

impl Debug for RunState {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let len = self.slots.lock().map(|s| s.len()).unwrap_or_default();
        f.debug_struct("RunState").field("slots", &len).finish()
    }
}

impl RunState {
    /// Creates an empty [`RunState`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the slot for `key`, or `None` if no slot exists.
    ///
    /// Returns an error if the slot holds a value of another type than `T`.
    pub fn get<T: Any + Send + Sync>(&self, key: u64) -> Result<Option<Arc<T>>> {
        let slots = self.lock()?;
        slots
            .get(&key)
            .map(|v| downcast(key, Arc::clone(v)))
            .transpose()
    }

    /// Returns the slot for `key`. If no slot exists, `init` creates one.
    ///
    /// Returns an error if the slot holds a value of another type than `T`.
    pub fn get_or_insert_with<T: Any + Send + Sync>(
        &self,
        key: u64,
        init: impl FnOnce() -> T,
    ) -> Result<Arc<T>> {
        let mut slots = self.lock()?;
        let slot = slots
            .entry(key)
            .or_insert_with(|| Arc::new(init()) as Arc<dyn Any + Send + Sync>);
        downcast(key, Arc::clone(slot))
    }

    fn lock(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, HashMap<u64, Arc<dyn Any + Send + Sync>>>> {
        self.slots
            .lock()
            .map_err(|_| internal_datafusion_err!("RunState mutex poisoned"))
    }
}

fn downcast<T: Any + Send + Sync>(
    key: u64,
    value: Arc<dyn Any + Send + Sync>,
) -> Result<Arc<T>> {
    value.downcast::<T>().map_err(|_| {
        internal_datafusion_err!(
            "RunState slot {key} does not hold a {}",
            std::any::type_name::<T>()
        )
    })
}

/// Per-execution context for [`PhysicalExpr::evaluate_with_context`].
///
/// The fields are private so that new fields can be added without a
/// breaking change. Build one with [`EvaluateCtx::new`] and the `with_*`
/// methods, or with `TaskContext::evaluate_ctx` in `datafusion-execution`.
///
/// Cloning is cheap: it copies at most one [`Arc`].
///
/// ```
/// # use std::sync::Arc;
/// # use datafusion_physical_expr_common::evaluate_ctx::{EvaluateCtx, RunState};
/// let ctx = EvaluateCtx::new().with_run_state(Arc::new(RunState::new()));
/// assert!(ctx.run_state().is_some());
/// assert!(EvaluateCtx::empty().run_state().is_none());
/// ```
///
/// [`PhysicalExpr::evaluate_with_context`]: crate::physical_expr::PhysicalExpr::evaluate_with_context
#[derive(Debug, Clone, Default)]
pub struct EvaluateCtx {
    run_state: Option<Arc<RunState>>,
}

static EMPTY: EvaluateCtx = EvaluateCtx { run_state: None };

thread_local! {
    static CURRENT: RefCell<Option<EvaluateCtx>> = const { RefCell::new(None) };
}

impl EvaluateCtx {
    /// Creates an empty context.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a shared empty context. Use it where no execution exists,
    /// for example in constant folding or in tests.
    pub fn empty() -> &'static EvaluateCtx {
        &EMPTY
    }

    /// Sets the per-run state.
    pub fn with_run_state(mut self, run_state: Arc<RunState>) -> Self {
        self.run_state = Some(run_state);
        self
    }

    /// Returns the per-run state, if any.
    pub fn run_state(&self) -> Option<&Arc<RunState>> {
        self.run_state.as_ref()
    }

    /// Returns `true` if this context carries no state.
    pub fn is_empty(&self) -> bool {
        self.run_state.is_none()
    }

    /// Runs `f` with `self` installed as the ambient context of this thread.
    ///
    /// An empty context does not touch the thread-local slot, so the cost on
    /// the contextless path is one branch.
    pub fn enter<R>(&self, f: impl FnOnce() -> R) -> R {
        if self.is_empty() {
            return f();
        }
        let prev = CURRENT.with(|c| c.replace(Some(self.clone())));
        struct Restore(Option<EvaluateCtx>);
        impl Drop for Restore {
            fn drop(&mut self) {
                let prev = self.0.take();
                CURRENT.with(|c| *c.borrow_mut() = prev);
            }
        }
        let _restore = Restore(prev);
        f()
    }

    /// Returns the ambient context installed by [`Self::enter`] on this
    /// thread, if any.
    pub fn current() -> Option<EvaluateCtx> {
        CURRENT.with(|c| c.borrow().clone())
    }

    /// Returns the ambient context, or an error if there is none.
    ///
    /// A context-requiring expression calls this from its plain `evaluate`.
    /// The error names `expr` so that the user can find the composite
    /// expression or call site that dropped the context.
    pub fn require_current(expr: &dyn fmt::Display) -> Result<EvaluateCtx> {
        match Self::current() {
            Some(ctx) => Ok(ctx),
            None => internal_err!(
                "{expr} needs an EvaluateCtx but was evaluated with \
                 PhysicalExpr::evaluate. Call evaluate_with_context instead, and \
                 make every composite expression above it forward the context"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_state_slots_are_typed_and_shared() {
        let state = RunState::new();
        let a = state.get_or_insert_with(1, || 10_u32).unwrap();
        let b = state.get_or_insert_with(1, || 20_u32).unwrap();
        assert_eq!((*a, *b), (10, 10));
        assert!(Arc::ptr_eq(&a, &b));
        assert!(state.get::<u32>(2).unwrap().is_none());
        assert!(state.get::<String>(1).is_err());
    }

    #[test]
    fn enter_installs_and_restores_ambient_ctx() {
        let outer = EvaluateCtx::new().with_run_state(Arc::new(RunState::new()));
        let inner = EvaluateCtx::new().with_run_state(Arc::new(RunState::new()));
        assert!(EvaluateCtx::current().is_none());
        outer.enter(|| {
            let cur = EvaluateCtx::current().unwrap();
            assert!(Arc::ptr_eq(
                cur.run_state().unwrap(),
                outer.run_state().unwrap()
            ));
            inner.enter(|| {
                let cur = EvaluateCtx::current().unwrap();
                assert!(Arc::ptr_eq(
                    cur.run_state().unwrap(),
                    inner.run_state().unwrap()
                ));
            });
            // An empty ctx keeps the outer ambient ctx.
            EvaluateCtx::empty().enter(|| assert!(EvaluateCtx::current().is_some()));
        });
        assert!(EvaluateCtx::current().is_none());
        assert!(EvaluateCtx::require_current(&"x").is_err());
    }
}
