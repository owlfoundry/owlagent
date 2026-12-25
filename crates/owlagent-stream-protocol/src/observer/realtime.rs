use owlagent_core::ResponseId;
use owlagent_harness::realtime::LiveOutput;
use serde_json::json;

use crate::{processor::EntityKind, wire::Event};

use super::{Batch, Error, HarnessAguiStreamObserver, Owner, Source};

pub(super) type PartKey = (Owner, ResponseId, String, u32, bool);

#[derive(Clone)]
pub(super) struct Transcript {
    id: String,
    text: String,
    visible: bool,
    closed: bool,
}

impl HarnessAguiStreamObserver {
    pub(super) fn live_output(
        &mut self,
        source: &Source<'_>,
        output: &LiveOutput,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let (part, text, final_text, voice) = match output {
            LiveOutput::Text { part, text } => (part, text, false, false),
            LiveOutput::TextFinal { part, text } => (part, text, true, false),
            LiveOutput::Transcript { part, text } => (part, text, false, true),
            LiveOutput::TranscriptFinal { part, text } => (part, text, true, true),
            // Audio travels through the live Harness session, not the durable display protocol.
            LiveOutput::Audio { .. } | LiveOutput::AudioFinal { .. } => return Ok(()),
        };
        let key = (
            source.owner.clone(),
            part.response.clone(),
            part.item_id.clone(),
            part.content_index,
            voice,
        );
        let mut transcript = if let Some(transcript) = self.live.get(&key) {
            if transcript.closed {
                return Err(Error::Source("realtime output after final"));
            }
            transcript.clone()
        } else {
            let id = self.allocate("message")?;
            let start = Event::TextMessageStart {
                header: source.base.clone(),
                subagent_run_id: source.owner.clone(),
                message_id: id.clone(),
                role: None,
                name: None,
            };
            let visible = self.visible(EntityKind::Message, &id, &start)?;
            if visible && !voice {
                batch.events.push(start);
            }
            Transcript {
                id,
                text: String::new(),
                visible,
                closed: false,
            }
        };
        let delta = if final_text && !voice {
            text.strip_prefix(&transcript.text)
                .ok_or(Error::Source("realtime final differs from published text"))?
        } else {
            text
        };
        if voice {
            if final_text {
                transcript.text.clone_from(text);
            } else {
                transcript.text.push_str(text);
            }
            if transcript.visible {
                batch.events.push(source.custom("owlagent.realtime.transcript", json!({"message_id":transcript.id, "role":"assistant", "text":transcript.text, "final":final_text})));
            }
        } else if transcript.visible {
            if !delta.is_empty() {
                batch.events.push(Event::TextMessageContent {
                    header: source.base.clone(),
                    subagent_run_id: source.owner.clone(),
                    message_id: transcript.id.clone(),
                    delta: delta.into(),
                });
            }
            if final_text {
                batch.events.push(Event::TextMessageEnd {
                    header: source.base.clone(),
                    subagent_run_id: source.owner.clone(),
                    message_id: transcript.id.clone(),
                });
            }
        }
        if !voice && !final_text {
            transcript.text.push_str(text);
        }
        transcript.closed = final_text;
        self.live.insert(key, transcript);
        Ok(())
    }

    pub(super) fn release_live(&mut self, source: &Source<'_>, batch: &mut Batch) {
        let keys = self
            .live
            .iter()
            .filter(|(key, _)| key.0 == source.owner)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in keys {
            if let Some(part) = self
                .live
                .remove(&key)
                .filter(|part| !key.4 && part.visible && !part.closed)
            {
                batch.events.push(Event::TextMessageEnd {
                    header: source.base.clone(),
                    subagent_run_id: source.owner.clone(),
                    message_id: part.id,
                });
            }
        }
    }
}
