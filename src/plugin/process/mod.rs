//! Remote command execution.
//!
//! Responsibilities are split so each file answers one question:
//!
//! * [`model`] — the wire shape and the process/registry data structures;
//! * [`policy`] — *may* this request run, and over which directories;
//! * [`sandbox`] — *how* the launcher is assembled (bubblewrap, descriptors);
//! * [`runner`] — *when* the file gate reopens, and what is reported;
//! * [`service`] — the API operations, including epoch and idempotency rules;
//! * [`execution`] — admission state and the descriptor that fences the export.
//!
//! Execution is opt-in: [`enable`] must succeed at startup before any command
//! is admitted, and it fails closed when bubblewrap cannot provide fd mounts
//! and user namespaces.

mod execution;
mod model;
mod receipts;
pub mod policy;
mod runner;
pub mod sandbox;
mod service;
mod subscription;

pub use execution::{enable, Execution};
pub use model::{Mount, Process, Registry, Request, Status};
pub use service::{cancel, start, start_command, status};
pub(crate) use service::{start_isolated_project_command, VERIFICATION_REQUEST_PREFIX};

pub mod http;
pub(crate) mod plugin;

mod contribution;

pub use plugin::Process as Plugin;

pub(crate) mod http_routes;
