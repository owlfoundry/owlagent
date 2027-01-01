use super::{Client, Method, Result, Value, read, submit};
use owlagent_protocol::automation::{
    BotInputReceipt, BotMessagePage, BotNote, BotSend, BotStatus, BotText, DictationRequest,
    DictationResponse, PushConfiguration, PushSubscriptionId, PushSubscriptionInput, Schedule,
    ScheduleInput, ScheduleListQuery, ScheduleOccurrence, SchedulePage, SchedulePreview,
    ScheduleRunPage, ScheduleRunQuery, ScheduleUpdate,
};

#[allow(
    clippy::missing_errors_doc,
    reason = "Shared transport and status error contract"
)]
impl Client {
    pub async fn schedules(&self, query: &ScheduleListQuery) -> Result<SchedulePage> {
        read(self.endpoint(Method::GET, &["schedules"])?.query(query)).await
    }
    pub async fn schedule(&self, id: &str) -> Result<Schedule> {
        read(self.endpoint(Method::GET, &["schedules", id])?).await
    }
    pub async fn preview_schedule(&self, input: &SchedulePreview) -> Result<Vec<i64>> {
        read(
            self.endpoint(Method::POST, &["schedules", "preview"])?
                .json(input),
        )
        .await
    }
    pub async fn create_schedule(&self, input: &ScheduleInput) -> Result<Schedule> {
        read(self.endpoint(Method::POST, &["schedules"])?.json(input)).await
    }
    pub async fn update_schedule(&self, id: &str, input: &ScheduleUpdate) -> Result<Schedule> {
        read(self.endpoint(Method::PUT, &["schedules", id])?.json(input)).await
    }
    pub async fn delete_schedule(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["schedules", id])?).await
    }
    pub async fn run_schedule_now(&self, id: &str) -> Result<ScheduleOccurrence> {
        read(self.endpoint(Method::POST, &["schedules", id, "run"])?).await
    }
    pub async fn schedule_occurrences(
        &self,
        id: &str,
        query: &ScheduleRunQuery,
    ) -> Result<ScheduleRunPage> {
        read(
            self.endpoint(Method::GET, &["schedules", id, "occurrences"])?
                .query(query),
        )
        .await
    }
    pub async fn schedule_occurrence(
        &self,
        id: &str,
        occurrence: &str,
    ) -> Result<ScheduleOccurrence> {
        read(self.endpoint(Method::GET, &["schedules", id, "occurrences", occurrence])?).await
    }
    pub async fn mark_schedule_occurrence_read(&self, id: &str, occurrence: &str) -> Result<()> {
        submit(self.endpoint(
            Method::POST,
            &["schedules", id, "occurrences", occurrence, "read"],
        )?)
        .await
    }
    pub async fn bot_status(&self) -> Result<BotStatus> {
        read(self.endpoint(Method::GET, &["bot"])?).await
    }
    pub async fn bot_messages(
        &self,
        before: Option<&str>,
        limit: Option<usize>,
    ) -> Result<BotMessagePage> {
        let mut request = self.endpoint(Method::GET, &["bot", "messages"])?;
        if let Some(before) = before {
            request = request.query(&[("before", before)]);
        }
        if let Some(limit) = limit {
            request = request.query(&[("limit", limit)]);
        }
        read(request).await
    }
    pub async fn send_bot_message(&self, text: String) -> Result<BotInputReceipt> {
        self.send_bot_input(&BotSend {
            text: Some(text),
            ..BotSend::default()
        })
        .await
    }
    pub async fn send_bot_input(&self, input: &BotSend) -> Result<BotInputReceipt> {
        read(
            self.endpoint(Method::POST, &["bot", "messages"])?
                .json(input),
        )
        .await
    }
    pub async fn set_bot_paused(&self, paused: bool) -> Result<()> {
        submit(self.endpoint(
            Method::POST,
            &["bot", if paused { "pause" } else { "resume" }],
        )?)
        .await
    }
    pub async fn trigger_bot_heartbeat(&self) -> Result<()> {
        submit(self.endpoint(Method::POST, &["bot", "heartbeat"])?).await
    }
    pub async fn mark_bot_read(&self) -> Result<()> {
        submit(self.endpoint(Method::POST, &["bot", "read"])?).await
    }
    pub async fn bot_notes(&self) -> Result<Vec<BotNote>> {
        read(self.endpoint(Method::GET, &["bot", "notes"])?).await
    }
    pub async fn bot_note(&self, id: &str) -> Result<BotText> {
        read(self.endpoint(Method::GET, &["bot", "notes", id])?).await
    }
    pub async fn write_bot_note(&self, id: &str, text: String) -> Result<()> {
        submit(
            self.endpoint(Method::PUT, &["bot", "notes", id])?
                .json(&BotText { text }),
        )
        .await
    }
    pub async fn clear_bot_note(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["bot", "notes", id])?).await
    }
    pub async fn push_configuration(&self) -> Result<PushConfiguration> {
        read(self.endpoint(Method::GET, &["push", "configuration"])?).await
    }
    pub async fn subscribe_push(
        &self,
        input: &PushSubscriptionInput,
    ) -> Result<PushSubscriptionId> {
        read(
            self.endpoint(Method::PUT, &["push", "subscription"])?
                .json(input),
        )
        .await
    }
    pub async fn unsubscribe_push(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["push", "subscriptions", id])?).await
    }
    pub async fn mark_push_active(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::POST, &["push", "subscriptions", id, "activity"])?).await
    }
    pub async fn test_push(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::POST, &["push", "subscriptions", id, "test"])?).await
    }
    pub async fn dictation(&self, input: &DictationRequest) -> Result<DictationResponse> {
        read(self.endpoint(Method::POST, &["dictation"])?.json(input)).await
    }
    /// Send stateless management MCP JSON-RPC. Notifications have no response.
    pub async fn automation_rpc(&self, version: &str, payload: &Value) -> Result<Option<Value>> {
        let response = self
            .endpoint(Method::POST, &["automation", "mcp"])?
            .header("MCP-Protocol-Version", version)
            .header(
                reqwest::header::ACCEPT,
                "application/json, text/event-stream",
            )
            .json(payload)
            .send()
            .await?
            .error_for_status()?;
        if response.status() == reqwest::StatusCode::ACCEPTED {
            Ok(None)
        } else {
            Ok(Some(response.json().await?))
        }
    }
}
