use std::{error, fmt};

/// Errors which can occur when making a [service call](crate::traits)
#[derive(Debug, PartialEq, Eq)]
pub enum CallError {
    /// The call timed out while waiting to be dequeued, acquire state, or execute
    Timeout(Timeout),
    /// The router was shut down
    RouterShutdown,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout(t) => write!(f, "{t}"),
            Self::RouterShutdown => write!(f, "router was shut down"),
        }
    }
}

impl error::Error for CallError {}

/// Points at which a [service call](crate::traits) may time out
#[derive(Debug, PartialEq, Eq)]
pub enum Timeout {
    /// This call was in the queue for longer than allowed.
    Dequeue,
    /// This call took too long to acquire the read or write guard on the backing state after being dequeued.
    AcquireState,
    /// This call took too long to execute after being dequeued and acquiring its state guard.
    Execute,
}

impl fmt::Display for Timeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dequeue => write!(f, "timeout in queue"),
            Self::AcquireState => write!(f, "timeout acquiring state"),
            Self::Execute => write!(f, "timeout executing"),
        }
    }
}

impl error::Error for Timeout {}
