pub mod call_ctx;
pub mod events;
pub mod router;
pub mod traits;

pub(crate) mod runtime;

pub use router::{InternalEventHandler, NotificationHandler, Router, Spawnable};
pub use trolley_macros::{Router, interface};

pub use traits::{Service, ServiceMut};

use std::time;
pub type Duration = time::Duration;
