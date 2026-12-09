//! BabelQueue RabbitMQ transport (broker-bindings section 2, AMQP 0-9-1) for Rust.
//!
//! [`RabbitMqTransport`] implements the core's [`Transport`](babelqueue::Transport) over RabbitMQ
//! with [`lapin`], a pure-Rust AMQP client (no C dependency): durable queues, the contract
//! properties and headers of sections 2.2 and 2.3 on every publish, `basic.get` with manual ack,
//! and the republish-then-ack release of section 2.5.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use babelqueue::App;
//! use babelqueue_rabbitmq::RabbitMqTransport;
//!
//! let transport = RabbitMqTransport::new("amqp://guest:guest@localhost:5672/%2f");
//! let app = App::new(transport).queue("orders").with_header_publisher().with_releaser();
//! # let _ = app;
//! # Ok(())
//! # }
//! ```
//!
//! The connection is lazy and rebuilt after a drop (section 2.6). Delays need an
//! `x-delayed-message` exchange (section 2.4, [`Options::exchange`] with [`ExchangeType::Delayed`]);
//! without one a release is immediate and [`RabbitMqTransport::publish_delayed`] is an error.
//!
//! Enable the `tls-rustls` feature for `amqps://` URLs.

#![forbid(unsafe_code)]

mod error;
mod options;
mod transport;

pub use error::UsageError;
pub use options::{ExchangeType, Options};
#[doc(hidden)]
pub use transport::__properties;
pub use transport::RabbitMqTransport;

/// The AMQP client types that appear in this crate's API, re-exported so a caller need not depend
/// on a matching `lapin` version to name them.
pub use lapin::{BasicProperties, Error as AmqpError};
