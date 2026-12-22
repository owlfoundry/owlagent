//! Identifiers, message primitives, usage, and error categories shared by OwlAgent.

macro_rules! identifier {
    ($(#[$docs:meta])* $name:ident) => {
        $(#[$docs])*
        #[derive(Clone, Debug, Eq, Hash, PartialEq)]
        pub struct $name(String);

        impl $name {
            /// Wraps an identifier supplied by the owning runtime or host.
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            /// Returns the identifier exactly as supplied.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

identifier!(
    /// Identifies a host-owned conversation thread.
    ThreadId
);
identifier!(
    /// Identifies one logical run, independently of individual model requests.
    RunId
);
identifier!(
    /// Identifies one model attempt within a run.
    ModelAttemptId
);

/// The origin of a basic conversation message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    /// Input supplied by the user.
    User,
    /// Output supplied by a model.
    Assistant,
}

/// A transport-independent message content part.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Content {
    /// Plain text content.
    Text(String),
}

/// An ordered collection of content parts from one origin.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Message {
    /// The origin of this message.
    pub role: Role,
    /// Content in message order.
    pub content: Vec<Content>,
}

/// Token usage reported for model work.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Usage {
    /// Tokens supplied as model input.
    pub input_tokens: u64,
    /// Tokens received as model output.
    pub output_tokens: u64,
}

/// Host-reported monetary value of usage, kept separate from token counts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Valuation {
    /// The unit in which the amount is denominated.
    pub currency: String,
    /// An exact decimal amount supplied by the valuation owner.
    pub amount: String,
}

/// Layer-neutral categories for reporting errors to hosts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    /// The input did not satisfy the receiving boundary's contract.
    InvalidInput,
    /// The operation was cancelled.
    Cancelled,
    /// The requested operation or resource is unavailable.
    Unavailable,
}

#[cfg(test)]
mod tests {
    use super::{ModelAttemptId, RunId, ThreadId};

    #[test]
    fn identifiers_preserve_their_opaque_values() {
        assert_eq!(ThreadId::new("thread-ä").as_str(), "thread-ä");
        let run = RunId::new("run-001");
        assert_eq!(run.as_str(), "run-001");
        assert_ne!(run, RunId::new("run-1"));
        assert_eq!(ModelAttemptId::new("attempt-01").as_str(), "attempt-01");
    }
}
