//! `trolley` is an async call dispatch and ordering library that allows users to make strict guarantees about concurrency limits,
//! execution ordering and priority, and manage preemptive out-of-band notification and event transmission and receipt.
//!
//! Fundamentally, `trolley` runs a type's backing state inside an async runtime, handling multiple concurrent service calls over
//! `&self` fenced around singular service calls over `&mut self`. Types that implement the traits that enable `trolley` to do
//! this are called `Router`s
//!
//! A router is defined by the following:
//! - [`Spawnable`]: Describes how the backing state is constructed, shut down, and the [`Spawnable::Event`] type it uses to send information to the outside world
//! - `#[derive(Router)]`: generates the router's specific handle type (how the outside world interacts with it), and `spawn()` to instantiate the state and internal runtime machinery for it
//! - `#[interface]` on an inherent `impl` block: its methods are turned into calls that can be invoked through the generated handle
//! - [`NotificationHandler`]: Optional notifications from the outside world, handled with `&mut self` and at higher priority than normal service calls. Can also be transmitted from functions internal to the router via the [`router::RouterCtx`], allowing for self-notification
//! - [`InternalEventHandler`]: Optional internal events, handled with `&self` and at higher priority than normal service calls. Can only be transmitted from within the router via the [`router::RouterCtx`]
//!
//! Calls, notifications, and internal events go through a single internal queuing system that transparently handles the higher priority of notifications and internal events. Because notifications and internal events
//! are dequeued with higher priority than calls, they are processed ahead of any calls that may be in the queue at the time the notification/internal event is sent.
//! All operations over `&mut self` wait for in-flight operations to finish to acquire exclusive access.
//!
//! The runtime runs on tokio until it is shut down through the handle passed to the spawner. Calling shutdown hands the backing state object over to [`Spawnable::shutdown`] and yields its result to the caller.

pub mod call_ctx;
pub mod events;
pub mod router;
pub mod traits;

pub(crate) mod runtime;

pub use router::{InternalEventHandler, NotificationHandler, Router, Spawnable};
pub use trolley_macros::{Router, interface};

pub use traits::{Service, ServiceMut};

use std::time;

/// A duration type to represent a span of time (TODO: just use `std::time` everywhere?)
pub type Duration = time::Duration;
