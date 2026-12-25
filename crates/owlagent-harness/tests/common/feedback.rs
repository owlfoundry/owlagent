use owlagent_harness::{
    checkpoint::CheckpointCandidate,
    tools::{DeferredFeedback, DeferredToolEntry, DeferredToolResume},
};

pub fn reverse_feedback(
    cut: &CheckpointCandidate,
    decide: impl Fn(&str) -> DeferredFeedback,
) -> DeferredToolResume {
    let batch = cut.state().deferred.as_ref().unwrap();
    DeferredToolResume {
        scope: batch.scope.clone(),
        response_id: batch.response_id.clone(),
        batch_id: batch.batch_id.clone(),
        entries: batch
            .targets
            .iter()
            .rev()
            .map(|target| DeferredToolEntry {
                request_id: target.request.request_id.clone(),
                occurrence: target.request.occurrence.clone(),
                feedback: decide(&target.request.target),
            })
            .collect(),
    }
}
