//! Host-bound stores for untrusted file and record memory.

pub mod file;
pub mod record;

#[cfg(feature = "mem0")]
pub mod mem0;

/// Egress of a bound store. Remote stores must declare their fixed destination host.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MemoryEgress {
    LocalOnly,
    RemoteHost(String),
}
