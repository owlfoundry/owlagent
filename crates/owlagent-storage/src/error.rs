/// Safe storage failures. Diagnostics omit Host paths and payload contents.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum StoreError {
    #[error("storage operation denied")]
    Denied,
    #[error("invalid storage reference")]
    InvalidRef,
    #[error("storage value unavailable")]
    Unavailable,
    #[error("storage integrity verification failed")]
    Integrity,
    #[error("invalid storage limit")]
    InvalidLimit,
    #[error("storage quota exceeded")]
    Quota,
    #[error("storage I/O failed")]
    Io,
    #[error("storage namespace is already owned")]
    Busy,
    /// Reconcile the result before retrying or retiring a publication pin.
    #[error("storage operation outcome unknown")]
    OutcomeUnknown,
}
