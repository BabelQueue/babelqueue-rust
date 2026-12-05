//! The wire codec: [`decode`] for the consumer side, [`make`] and [`Envelope::encode`](crate::Envelope::encode)
//! for the producer side, and the strict serializer proxy both build on.

pub(crate) mod decode;
pub(crate) mod encode;
pub(crate) mod strict;
