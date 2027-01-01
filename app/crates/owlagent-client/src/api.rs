//! Typed v1 requests. All methods propagate transport, HTTP status (including CAS
//! conflicts), and decoding errors. Never retry an uncertain write.
use super::Client;
mod automation;
use anyhow::{Result, ensure};
use owlagent_protocol::{
    Account, AccountPatch, Accounts, AcpOptions, AcpOptionsUpdate, AcpPresetStatus, AcpProbe,
    Approval, Callback, CompactThread, ConfigPatch, ConfigStatus, DisplayCursor, DisplayPage,
    DisplayWindow, EnvdStatus, HeadFence, Inbox, InboxBulk, InboxItem, InboxSection, InboxState,
    InteractionResponse, KeyInput, Login, LoginChallenge, LoginStatus, McpOAuthLogin, McpProbe,
    McpServer, McpTrustRequest, MetadataPatch, ModelControlView, ModelDiscovery, ModelRequest,
    Project, ResolveCwd, Run, Selectors, StartRun, Steer, SteeringReceipt, Summary, Thread,
    ThreadContext, ThreadReadFence,
};
use reqwest::{Method, RequestBuilder, Url};
use serde::de::DeserializeOwned;
use serde_json::Value;

async fn read<T: DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    Ok(request.send().await?.error_for_status()?.json().await?)
}
async fn submit(request: RequestBuilder) -> Result<()> {
    request.send().await?.error_for_status()?;
    Ok(())
}

#[allow(
    clippy::missing_errors_doc,
    reason = "All endpoints share the module's transport and status error contract"
)]
impl Client {
    fn endpoint(&self, method: Method, segments: &[&str]) -> Result<RequestBuilder> {
        ensure!(
            segments.iter().all(|s| !matches!(*s, "" | "." | "..")),
            "invalid resource identifier"
        );
        let target = self.target.borrow();
        let mut url = Url::parse(&target.url)?;
        url.path_segments_mut()
            .expect("HTTP origin")
            .extend(["api", "v1"])
            .extend(segments);
        let request = self.http.request(method, url);
        Ok(super::authorize(request, &target.url, &target.key))
    }

    pub async fn projects(&self) -> Result<Vec<Project>> {
        read(self.endpoint(Method::GET, &["projects"])?).await
    }
    pub async fn workspace(&self, roots: &[String]) -> Result<Vec<String>> {
        read(
            self.endpoint(Method::POST, &["projects", "workspace"])?
                .json(roots),
        )
        .await
    }
    pub async fn resolve_cwd(&self, cwd: &str) -> Result<Option<Project>> {
        read(
            self.endpoint(Method::POST, &["projects", "resolve-cwd"])?
                .json(&ResolveCwd { cwd: cwd.into() }),
        )
        .await
    }
    pub async fn thread_page(
        &self,
        before: Option<&str>,
        archived: bool,
        include_archived: bool,
        limit: usize,
    ) -> Result<Vec<Thread>> {
        read(
            self.endpoint(Method::GET, &["threads"])?
                .query(&[("before", before)])
                .query(&[
                    ("archived", archived),
                    ("include_archived", include_archived),
                ])
                .query(&[("limit", limit)]),
        )
        .await
    }
    pub async fn upload_attachment(
        &self,
        id: &str,
        data: Vec<u8>,
    ) -> Result<owlagent_protocol::Attachment> {
        read(
            self.endpoint(Method::POST, &["threads", id, "attachments"])?
                .body(data),
        )
        .await
    }
    pub async fn model_auth_status(
        &self,
        model: &str,
    ) -> Result<owlagent_protocol::ModelAuthStatus> {
        read(
            self.endpoint(Method::GET, &["auth", "model-status"])?
                .query(&[("model", model)]),
        )
        .await
    }
    pub async fn global_selectors(&self) -> Result<Selectors> {
        read(
            self.endpoint(Method::GET, &["selectors"])?
                .query(&[("global", true)]),
        )
        .await
    }
    pub async fn selectors(&self) -> Result<Selectors> {
        read(self.endpoint(Method::GET, &["selectors"])?).await
    }
    pub async fn project_selectors(&self, project_id: &str) -> Result<Selectors> {
        read(
            self.endpoint(Method::GET, &["selectors"])?
                .query(&[("project_id", project_id)]),
        )
        .await
    }
    pub async fn discover_models(&self, provider: &str) -> Result<ModelDiscovery> {
        read(
            self.endpoint(Method::POST, &["models", "discover"])?
                .json(&ModelRequest {
                    provider_id: Some(provider.into()),
                    model_spec: None,
                }),
        )
        .await
    }
    pub async fn acp_presets(&self) -> Result<Vec<AcpPresetStatus>> {
        read(self.endpoint(Method::GET, &["acp", "presets"])?).await
    }
    pub async fn probe_agent(&self, id: &str) -> Result<AcpProbe> {
        read(self.endpoint(Method::POST, &["agents", id, "acp", "probe"])?).await
    }
    pub async fn setup_acp_session(
        &self,
        thread: &str,
        setup: &owlagent_protocol::AcpSessionSetup,
    ) -> Result<AcpOptions> {
        read(
            self.endpoint(Method::POST, &["threads", thread, "acp", "session"])?
                .json(setup),
        )
        .await
    }
    pub async fn acp_options(&self, thread: &str) -> Result<AcpOptions> {
        read(self.endpoint(Method::GET, &["threads", thread, "acp", "options"])?).await
    }
    pub async fn update_acp_options(
        &self,
        thread: &str,
        update: &AcpOptionsUpdate,
    ) -> Result<AcpOptions> {
        read(
            self.endpoint(Method::PUT, &["threads", thread, "acp", "options"])?
                .json(update),
        )
        .await
    }
    pub async fn mcp_servers(&self, project: Option<&str>) -> Result<Vec<McpServer>> {
        let mut request = self.endpoint(Method::GET, &["mcp"])?;
        if let Some(project) = project {
            request = request.query(&[("project_id", project)]);
        }
        read(request).await
    }
    pub async fn probe_mcp(&self, id: &str, project: Option<&str>) -> Result<McpProbe> {
        let mut request = self.endpoint(Method::POST, &["mcp", id, "probe"])?;
        if let Some(project) = project {
            request = request.query(&[("project_id", project)]);
        }
        read(request).await
    }
    pub async fn mcp_login(&self, id: &str, input: &McpOAuthLogin) -> Result<LoginChallenge> {
        read(
            self.endpoint(Method::POST, &["mcp", id, "oauth", "login"])?
                .json(input),
        )
        .await
    }
    pub async fn mcp_logout(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["mcp", id, "oauth"])?).await
    }
    pub async fn trust_mcp(
        &self,
        project: &str,
        id: &str,
        request: &McpTrustRequest,
    ) -> Result<()> {
        submit(
            self.endpoint(Method::POST, &["projects", project, "mcp", id, "trust"])?
                .json(request),
        )
        .await
    }
    pub async fn revoke_mcp_trust(&self, project: &str, id: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["projects", project, "mcp", id, "trust"])?).await
    }
    pub async fn respond_to_interaction(
        &self,
        thread: &str,
        id: &str,
        response: &InteractionResponse,
    ) -> Result<()> {
        submit(
            self.endpoint(
                Method::POST,
                &["threads", thread, "interactions", id, "respond"],
            )?
            .json(response),
        )
        .await
    }
    pub async fn respond_to_owned_interaction(
        &self,
        thread: &str,
        id: &str,
        response: &InteractionResponse,
        goal_root: &str,
    ) -> Result<()> {
        submit(
            self.endpoint(
                Method::POST,
                &["threads", thread, "interactions", id, "respond"],
            )?
            .header(owlagent_protocol::RUN_RESERVATION_HEADER, goal_root)
            .json(response),
        )
        .await
    }
    pub async fn config_status(&self) -> Result<ConfigStatus> {
        read(self.endpoint(Method::GET, &["config", "status"])?).await
    }
    pub async fn thread(&self, id: &str) -> Result<Thread> {
        read(self.endpoint(Method::GET, &["threads", id])?).await
    }
    /// A revision conflict returns the current Goal and its typed reason.
    pub async fn edit_goal(
        &self,
        id: &str,
        edit: &owlagent_protocol::EditGoal,
    ) -> Result<owlagent_protocol::GoalEditResult> {
        let response = self
            .endpoint(Method::PATCH, &["threads", id, "goal"])?
            .json(edit)
            .send()
            .await?;
        let response = if response.status() == reqwest::StatusCode::CONFLICT {
            response
        } else {
            response.error_for_status()?
        };
        Ok(response.json().await?)
    }
    pub async fn cancel_goal(
        &self,
        id: &str,
        continuation: String,
    ) -> Result<owlagent_protocol::GoalView> {
        read(
            self.endpoint(Method::POST, &["threads", id, "cancel-goal"])?
                .json(&owlagent_protocol::CancelGoal {
                    expected_continuation_id: continuation,
                }),
        )
        .await
    }
    pub async fn subagents(
        &self,
        thread: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<owlagent_protocol::SubagentPage> {
        read(
            self.endpoint(Method::GET, &["threads", thread, "subagents"])?
                .query(&[("cursor", cursor)])
                .query(&[("limit", limit)]),
        )
        .await
    }
    pub async fn preview_subagent_import(
        &self,
        source: &owlagent_protocol::ImportSubagents,
    ) -> Result<owlagent_protocol::SubagentImportPreview> {
        read(
            self.endpoint(Method::POST, &["subagents", "import", "preview"])?
                .json(source),
        )
        .await
    }
    pub async fn apply_subagent_import(
        &self,
        request: &owlagent_protocol::ApplySubagentImport,
    ) -> Result<owlagent_protocol::SubagentImportPreview> {
        read(
            self.endpoint(Method::POST, &["subagents", "import", "apply"])?
                .json(request),
        )
        .await
    }
    pub async fn content_plugins(&self) -> Result<Vec<owlagent_protocol::ContentPlugin>> {
        read(self.endpoint(Method::GET, &["content-plugins"])?).await
    }
    pub async fn install_content_plugin(
        &self,
        request: &owlagent_protocol::InstallContentPlugin,
    ) -> Result<owlagent_protocol::ContentPlugin> {
        read(
            self.endpoint(Method::POST, &["content-plugins", "install"])?
                .json(request),
        )
        .await
    }
    pub async fn remove_content_plugin(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["content-plugins", id])?).await
    }
    pub async fn delete(&self, thread: &Thread) -> Result<()> {
        submit(
            self.endpoint(Method::DELETE, &["threads", &thread.thread_id])?
                .query(&[("expected_metadata_version", thread.metadata_version)]),
        )
        .await
    }
    pub async fn delete_family(
        &self,
        thread: &Thread,
        stop_active: bool,
        cascade_workers: bool,
    ) -> Result<()> {
        submit(
            self.endpoint(Method::DELETE, &["threads", &thread.thread_id])?
                .query(&[("expected_metadata_version", thread.metadata_version)])
                .query(&[
                    ("stop_active", stop_active),
                    ("cascade_workers", cascade_workers),
                ]),
        )
        .await
    }
    pub async fn create_worker(
        &self,
        id: &str,
        input: &owlagent_protocol::CreateWorker,
    ) -> Result<Thread> {
        read(
            self.endpoint(Method::POST, &["threads", id, "workers"])?
                .json(input),
        )
        .await
    }
    pub async fn skills(&self, id: &str) -> Result<Vec<owlagent_protocol::SkillInfo>> {
        read(
            self.endpoint(Method::GET, &["skills"])?
                .query(&[("thread_id", id)]),
        )
        .await
    }
    pub async fn patch_metadata(&self, id: &str, patch: &MetadataPatch) -> Result<Thread> {
        read(
            self.endpoint(Method::PATCH, &["threads", id, "metadata"])?
                .json(patch),
        )
        .await
    }
    pub async fn patch_config(&self, id: &str, patch: &ConfigPatch) -> Result<Thread> {
        read(
            self.endpoint(Method::PATCH, &["threads", id, "config"])?
                .json(patch),
        )
        .await
    }
    pub async fn model_controls(
        &self,
        thread: &str,
        model: Option<&str>,
    ) -> Result<ModelControlView> {
        read(
            self.endpoint(Method::GET, &["models", "controls"])?
                .query(&[("thread_id", Some(thread)), ("model_id", model)]),
        )
        .await
    }
    pub async fn patch_session_config(&self, id: &str, patch: &ConfigPatch) -> Result<Thread> {
        read(
            self.endpoint(Method::PATCH, &["threads", id, "config"])?
                .query(&[("workspace_session", true)])
                .json(patch),
        )
        .await
    }
    pub async fn fork(&self, thread: &Thread) -> Result<Thread> {
        self.fork_request(thread, None, None, None, std::collections::BTreeMap::new())
            .await
    }
    pub async fn branch_points(&self, id: &str) -> Result<owlagent_protocol::BranchPoints> {
        read(self.endpoint(Method::GET, &["threads", id, "branch-points"])?).await
    }
    pub async fn edit_message(
        &self,
        id: &str,
        input: &owlagent_protocol::EditMessage,
    ) -> Result<Run> {
        read(
            self.endpoint(Method::POST, &["threads", id, "edit-message"])?
                .json(input),
        )
        .await
    }
    pub async fn fork_from(
        &self,
        id: &str,
        head: HeadFence,
        from_cut_id: String,
    ) -> Result<Thread> {
        read(self.endpoint(Method::POST, &["threads", id, "fork"])?.json(
            &owlagent_protocol::ForkThread {
                head,
                from_cut_id: Some(from_cut_id),
                workspace: None,
                system_prompt_append: None,
                acp_options: std::collections::BTreeMap::new(),
                acp_ancestry: None,
            },
        ))
        .await
    }
    pub async fn fork_session(
        &self,
        thread: &Thread,
        workspace: owlagent_protocol::SessionWorkspace,
        system_prompt_append: Option<String>,
        acp_ancestry: Option<Vec<String>>,
        acp_options: std::collections::BTreeMap<String, owlagent_protocol::AcpOptionValue>,
    ) -> Result<Thread> {
        self.fork_request(
            thread,
            Some(workspace),
            system_prompt_append,
            acp_ancestry,
            acp_options,
        )
        .await
    }
    async fn fork_request(
        &self,
        thread: &Thread,
        workspace: Option<owlagent_protocol::SessionWorkspace>,
        system_prompt_append: Option<String>,
        acp_ancestry: Option<Vec<String>>,
        acp_options: std::collections::BTreeMap<String, owlagent_protocol::AcpOptionValue>,
    ) -> Result<Thread> {
        read(
            self.endpoint(Method::POST, &["threads", &thread.thread_id, "fork"])?
                .json(&owlagent_protocol::ForkThread {
                    head: HeadFence {
                        expected_cut_id: thread.selected_cut_id.clone(),
                        writer_epoch: thread.writer_epoch,
                        history_revision: Some(thread.history_revision),
                    },
                    from_cut_id: None,
                    workspace,
                    system_prompt_append,
                    acp_ancestry,
                    acp_options,
                }),
        )
        .await
    }
    pub async fn clear_context(&self, thread: &Thread) -> Result<Thread> {
        self.fenced(thread, "clear-context").await
    }
    pub async fn compact_thread(
        &self,
        thread: &Thread,
        instruction: Option<String>,
    ) -> Result<Run> {
        read(
            self.endpoint(Method::POST, &["threads", &thread.thread_id, "compact"])?
                .json(&CompactThread {
                    instruction,
                    expected_cut_id: Some(thread.selected_cut_id.clone()),
                    writer_epoch: Some(thread.writer_epoch),
                }),
        )
        .await
    }
    pub async fn thread_context(&self, thread: &str) -> Result<ThreadContext> {
        read(self.endpoint(Method::GET, &["threads", thread, "context"])?).await
    }
    async fn fenced(&self, thread: &Thread, op: &str) -> Result<Thread> {
        read(
            self.endpoint(Method::POST, &["threads", &thread.thread_id, op])?
                .json(&HeadFence {
                    expected_cut_id: thread.selected_cut_id.clone(),
                    writer_epoch: thread.writer_epoch,
                    history_revision: Some(thread.history_revision),
                }),
        )
        .await
    }
    pub async fn display(&self, id: &str, cursor: Option<DisplayCursor>) -> Result<DisplayWindow> {
        self.display_window(id, cursor, 10).await
    }
    pub async fn display_replay(
        &self,
        id: &str,
        cursor: Option<DisplayCursor>,
    ) -> Result<DisplayWindow> {
        self.display_window(id, cursor, 5).await
    }
    async fn display_window(
        &self,
        id: &str,
        cursor: Option<DisplayCursor>,
        limit: usize,
    ) -> Result<DisplayWindow> {
        let mut request = self
            .endpoint(Method::GET, &["threads", id, "display"])?
            .query(&[("view", "conversation")])
            .query(&[("limit", limit)]);
        if let Some(cursor) = cursor {
            request = request.query(&cursor);
        }
        read(request).await
    }
    pub async fn context_percent(&self, id: &str) -> Result<Option<u64>> {
        Ok(self.thread(id).await?.context_percent())
    }
    pub async fn display_page(&self, id: &str, digest: &str) -> Result<DisplayPage> {
        read(self.endpoint(Method::GET, &["threads", id, "display", "pages", digest])?).await
    }
    pub async fn current_status(&self) -> Result<owlagent_protocol::Status> {
        read(self.endpoint(Method::GET, &["status"])?).await
    }
    pub async fn work(&self, id: &str) -> Result<Value> {
        read(self.endpoint(Method::GET, &["threads", id, "work"])?).await
    }
    pub async fn pending_executions(&self, id: &str) -> Result<Vec<Value>> {
        read(self.endpoint(Method::GET, &["threads", id, "executions"])?).await
    }
    pub async fn recent_usage(&self) -> Result<Vec<Value>> {
        read(self.endpoint(Method::GET, &["usage", "recent"])?).await
    }
    pub async fn usage_ledger(
        &self,
        days: u16,
        project_id: Option<&str>,
    ) -> Result<owlagent_protocol::UsageLedger> {
        let request = self
            .endpoint(Method::GET, &["usage"])?
            .query(&[("days", days)]);
        read(if let Some(project) = project_id {
            request.query(&[("project_id", project)])
        } else {
            request
        })
        .await
    }
    pub async fn memory_scopes(&self) -> Result<Vec<owlagent_protocol::MemoryScope>> {
        read(self.endpoint(Method::GET, &["memory", "scopes"])?).await
    }
    pub async fn memory_files(
        &self,
        scope: &str,
        path: Option<&str>,
    ) -> Result<Vec<owlagent_protocol::MemoryFile>> {
        read(
            self.endpoint(Method::GET, &["memory", scope, "files"])?
                .query(&[("path", path)]),
        )
        .await
    }
    pub async fn memory_history(
        &self,
        scope: &str,
        before: Option<i64>,
        limit: Option<u32>,
    ) -> Result<owlagent_protocol::MemoryRevisionPage> {
        read(
            self.endpoint(Method::GET, &["memory", scope, "history"])?
                .query(&[("before", before)])
                .query(&[("limit", limit)]),
        )
        .await
    }
    pub async fn memory_revisions(
        &self,
        scope: &str,
        path: &str,
        before: Option<i64>,
        limit: Option<u32>,
    ) -> Result<owlagent_protocol::MemoryRevisionPage> {
        read(
            self.endpoint(Method::GET, &["memory", scope, "revisions"])?
                .query(&[("path", path)])
                .query(&[("before", before)])
                .query(&[("limit", limit)]),
        )
        .await
    }
    pub async fn write_memory_file(
        &self,
        scope: &str,
        request: &owlagent_protocol::MemoryWrite,
    ) -> Result<owlagent_protocol::MemoryFile> {
        read(
            self.endpoint(Method::PUT, &["memory", scope, "files"])?
                .json(request),
        )
        .await
    }
    pub async fn restore_memory_file(
        &self,
        scope: &str,
        request: &owlagent_protocol::MemoryRestore,
    ) -> Result<owlagent_protocol::MemoryFile> {
        read(
            self.endpoint(Method::POST, &["memory", scope, "restore"])?
                .json(request),
        )
        .await
    }
    pub async fn runs(&self) -> Result<Vec<Run>> {
        read(self.endpoint(Method::GET, &["runs"])?).await
    }
    pub async fn active_runs(&self) -> Result<Vec<Run>> {
        read(
            self.endpoint(Method::GET, &["runs"])?
                .query(&[("active", true)]),
        )
        .await
    }
    pub async fn admit(&self, id: &str, input: &StartRun) -> Result<Run> {
        read(
            self.endpoint(Method::POST, &["threads", id, "runs"])?
                .json(input),
        )
        .await
    }
    fn operation(&self, run: &Run, op: &str) -> Result<RequestBuilder> {
        self.endpoint(
            Method::POST,
            &["threads", &run.thread_id, "runs", &run.run_id, op],
        )
    }
    pub async fn steer(&self, run: &Run, input: &Steer) -> Result<SteeringReceipt> {
        read(self.operation(run, "steer")?.json(input)).await
    }
    pub async fn steering_receipt(&self, run: &Run, submission: &str) -> Result<SteeringReceipt> {
        read(self.endpoint(
            Method::GET,
            &[
                "threads",
                &run.thread_id,
                "runs",
                &run.run_id,
                "steering",
                submission,
            ],
        )?)
        .await
    }
    pub async fn cancel(&self, run: &Run) -> Result<()> {
        submit(self.operation(run, "cancel")?).await
    }
    pub async fn cancel_owned(
        &self,
        run: &Run,
        successor: &str,
    ) -> Result<owlagent_protocol::CancelRun> {
        read(
            self.operation(run, "cancel")?
                .header(owlagent_protocol::RUN_RESERVATION_HEADER, successor),
        )
        .await
    }
    pub async fn approve_owned(
        &self,
        run: &Run,
        approval: &Approval,
        successor: &str,
    ) -> Result<Run> {
        read(
            self.operation(run, "approvals")?
                .header(owlagent_protocol::RUN_RESERVATION_HEADER, successor)
                .json(approval),
        )
        .await
    }
    pub async fn admit_owned(&self, thread: &str, input: &StartRun, run_id: &str) -> Result<Run> {
        read(
            self.endpoint(Method::POST, &["threads", thread, "runs"])?
                .header(owlagent_protocol::RUN_RESERVATION_HEADER, run_id)
                .json(input),
        )
        .await
    }
    pub async fn lookup_run(&self, thread: &str, run_id: &str) -> Result<Option<Run>> {
        let runs: Vec<Run> = read(
            self.endpoint(Method::GET, &["runs"])?
                .query(&[("run_id", run_id)]),
        )
        .await?;
        Ok(runs
            .into_iter()
            .find(|run| run.thread_id == thread && run.run_id == run_id))
    }
    pub async fn approve(&self, run: &Run, approval: &Approval) -> Result<Run> {
        read(self.operation(run, "approvals")?.json(approval)).await
    }
    pub async fn patch_account(&self, id: &str, patch: AccountPatch) -> Result<Account> {
        read(
            self.endpoint(Method::PATCH, &["auth", "accounts", id])?
                .json(&patch),
        )
        .await
    }
    pub async fn accounts(&self) -> Result<Accounts> {
        read(self.endpoint(Method::GET, &["auth", "accounts"])?).await
    }
    pub async fn quotas(&self) -> Result<owlagent_protocol::QuotaList> {
        read(self.endpoint(Method::GET, &["auth", "quotas"])?).await
    }
    pub async fn refresh_quotas(&self) -> Result<owlagent_protocol::QuotaList> {
        read(self.endpoint(Method::POST, &["auth", "quotas", "refresh"])?).await
    }
    pub async fn copilot_sources(&self) -> Result<owlagent_protocol::CopilotSources> {
        read(self.endpoint(Method::GET, &["auth", "accounts", "copilot", "sources"])?).await
    }
    pub async fn select_copilot_source(
        &self,
        request: &owlagent_protocol::CopilotSelection,
    ) -> Result<()> {
        submit(
            self.endpoint(Method::PUT, &["auth", "accounts", "copilot", "selection"])?
                .json(request),
        )
        .await
    }
    pub async fn unbind_copilot_source(&self) -> Result<()> {
        submit(self.endpoint(
            Method::DELETE,
            &["auth", "accounts", "copilot", "selection"],
        )?)
        .await
    }
    pub async fn sign_out_shared_copilot_file(
        &self,
        request: &owlagent_protocol::CopilotSharedSignOut,
    ) -> Result<()> {
        submit(
            self.endpoint(
                Method::POST,
                &["auth", "accounts", "copilot", "sign-out-shared-file"],
            )?
            .json(request),
        )
        .await
    }
    pub async fn import_account(&self, provider: &str) -> Result<Account> {
        read(self.endpoint(Method::POST, &["auth", "import", provider])?).await
    }
    pub async fn login_start(&self, provider: &str, login: &Login) -> Result<LoginChallenge> {
        read(
            self.endpoint(Method::POST, &["auth", "login", provider])?
                .json(login),
        )
        .await
    }
    pub async fn login_callback(&self, id: &str, callback: &Callback) -> Result<()> {
        submit(
            self.endpoint(Method::POST, &["auth", "login", "sessions", id, "callback"])?
                .json(callback),
        )
        .await
    }
    pub async fn login_status(&self, id: &str) -> Result<LoginStatus> {
        read(self.endpoint(Method::GET, &["auth", "login", "sessions", id])?).await
    }
    pub async fn logout(&self, provider: &str, account: &str) -> Result<()> {
        submit(self.endpoint(Method::POST, &["auth", "logout", provider, account])?).await
    }
    pub async fn keys(&self) -> Result<Vec<String>> {
        Ok(self.accounts().await?.keys)
    }
    pub async fn set_key(&self, name: &str, key: &KeyInput) -> Result<()> {
        submit(
            self.endpoint(Method::PUT, &["auth", "keys", name])?
                .json(key),
        )
        .await
    }
    pub async fn delete_key(&self, name: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["auth", "keys", name])?).await
    }
    pub async fn host_files(
        &self,
        query: &owlagent_protocol::host::HostList,
    ) -> Result<owlagent_protocol::host::HostDirectory> {
        read(self.endpoint(Method::GET, &["host", "files"])?.query(query)).await
    }
    pub async fn host_file(
        &self,
        query: &owlagent_protocol::host::HostPath,
    ) -> Result<owlagent_protocol::host::HostFile> {
        read(
            self.endpoint(Method::GET, &["host", "files", "content"])?
                .query(query),
        )
        .await
    }
    pub async fn write_host_file(
        &self,
        input: &owlagent_protocol::host::HostWrite,
    ) -> Result<owlagent_protocol::host::HostRevision> {
        read(
            self.endpoint(Method::PUT, &["host", "files", "content"])?
                .json(input),
        )
        .await
    }
    pub async fn envd_status(&self) -> Result<EnvdStatus> {
        read(self.endpoint(Method::GET, &["envd"])?).await
    }
    pub async fn envd_start(&self) -> Result<EnvdStatus> {
        read(self.endpoint(Method::POST, &["envd", "start"])?).await
    }
    pub async fn envd_stop(&self) -> Result<()> {
        submit(self.endpoint(Method::POST, &["envd", "stop"])?).await
    }
    pub async fn envd_reinstall(&self) -> Result<owlagent_protocol::EnvdInstallation> {
        read(
            self.endpoint(Method::POST, &["envd", "reinstall"])?
                .timeout(std::time::Duration::from_secs(110)),
        )
        .await
    }
    pub async fn envd_check(&self) -> Result<EnvdStatus> {
        read(self.endpoint(Method::POST, &["envd", "check"])?).await
    }

    /// Includes the bearer secret. Present only on a user's explicit local `WebUI` request.
    pub fn webui_url(&self) -> Result<String> {
        let target = self.target.borrow();
        let mut url = Url::parse(&target.url)?;
        ensure!(
            url.host_str()
                .is_some_and(|host| matches!(host, "127.0.0.1" | "localhost" | "[::1]")),
            "WebUI requires a local daemon"
        );
        let mut fragment = url.query_pairs_mut();
        fragment.append_pair("api_key", &target.key);
        drop(fragment);
        let key = url.query().unwrap_or_default().to_owned();
        url.set_query(None);
        url.set_fragment(Some(&key));
        Ok(url.into())
    }
}

#[allow(
    clippy::missing_errors_doc,
    reason = "uses the common request and decoding error contract"
)]
impl Client {
    pub async fn coordination(
        &self,
        id: &str,
        patch: &owlagent_protocol::CoordinationPatch,
    ) -> Result<Thread> {
        read(self.endpoint(Method::PATCH, &["threads", id])?.json(patch)).await
    }
    pub async fn drain_mailbox(&self, id: &str) -> Result<owlagent_protocol::MailboxDelivery> {
        read(self.endpoint(Method::POST, &["threads", id, "mailbox", "drain"])?).await
    }
    pub async fn retry_pending_prompt(&self, id: &str, execution_id: &str) -> Result<Run> {
        read(
            self.endpoint(Method::POST, &["threads", id, "pending-prompt", "retry"])?
                .json(&owlagent_protocol::RetryPromptRequest {
                    retry_of: execution_id.to_owned(),
                    source_id: None,
                }),
        )
        .await
    }
    pub async fn retry_run(&self, id: &str, run: &str) -> Result<Run> {
        read(self.endpoint(Method::POST, &["threads", id, "runs", run, "retry"])?).await
    }
    pub async fn inbox(&self, limit: Option<u16>) -> Result<owlagent_protocol::Inbox> {
        self.inbox_before(limit, None).await
    }
    pub async fn inbox_before(
        &self,
        limit: Option<u16>,
        before: Option<&str>,
    ) -> Result<owlagent_protocol::Inbox> {
        self.inbox_section(InboxState::Open, None, limit, before)
            .await
    }
    pub async fn inbox_section(
        &self,
        state: InboxState,
        section: Option<InboxSection>,
        limit: Option<u16>,
        before: Option<&str>,
    ) -> Result<Inbox> {
        read(
            self.endpoint(Method::GET, &["inbox"])?
                .query(&[("state", state)])
                .query(&[("section", section)])
                .query(&[("limit", limit)])
                .query(&[("before", before)]),
        )
        .await
    }
    pub async fn summary(&self) -> Result<Summary> {
        read(self.endpoint(Method::GET, &["summary"])?).await
    }
    pub async fn set_thread_unread(&self, thread: &Thread, unread: bool) -> Result<Thread> {
        let action = if unread { "unread" } else { "read" };
        let fence = ThreadReadFence {
            read_state_version: thread.read_state_version,
            completion_version: Some(thread.completion_version),
        };
        read(
            self.endpoint(Method::POST, &["threads", &thread.thread_id, action])?
                .json(&fence),
        )
        .await
    }
    pub async fn inbox_item(&self, item: &str) -> Result<InboxItem> {
        read(self.endpoint(Method::GET, &["inbox", item])?).await
    }
    pub async fn unread_inbox_item(&self, item: &str) -> Result<()> {
        submit(self.endpoint(Method::POST, &["inbox", item, "unread"])?).await
    }
    pub async fn finish_inbox_item(&self, item: &str, done: bool) -> Result<()> {
        let action = if done { "done" } else { "reopen" };
        submit(self.endpoint(Method::POST, &["inbox", item, action])?).await
    }
    pub async fn read_inbox_section(&self, section: Option<InboxSection>) -> Result<()> {
        submit(
            self.endpoint(Method::POST, &["inbox", "read-all"])?
                .json(&InboxBulk { section }),
        )
        .await
    }
    pub async fn finish_inbox_section(&self, section: Option<InboxSection>) -> Result<()> {
        submit(
            self.endpoint(Method::POST, &["inbox", "done-all"])?
                .json(&InboxBulk { section }),
        )
        .await
    }
    pub async fn read_inbox_item(&self, item: &str) -> Result<()> {
        submit(self.endpoint(Method::POST, &["inbox", item, "read"])?).await
    }
    pub async fn read_all_inbox(&self) -> Result<()> {
        self.read_inbox_section(None).await
    }
    pub async fn post_inbox(
        &self,
        id: &str,
        entry: &owlagent_protocol::PostInbox,
    ) -> Result<owlagent_protocol::InboxItem> {
        read(
            self.endpoint(Method::POST, &["threads", id, "inbox"])?
                .json(entry),
        )
        .await
    }
    pub async fn thread_links(&self, id: &str) -> Result<Vec<owlagent_protocol::ThreadLink>> {
        Ok(self.thread_links_view(id).await?.links)
    }
    pub async fn thread_links_view(&self, id: &str) -> Result<owlagent_protocol::ThreadLinks> {
        read(self.endpoint(Method::GET, &["threads", id, "links"])?).await
    }
    pub async fn link_thread_resource(
        &self,
        id: &str,
        resource: &owlagent_protocol::LinkResource,
    ) -> Result<owlagent_protocol::ThreadLink> {
        read(
            self.endpoint(Method::POST, &["threads", id, "links"])?
                .json(resource),
        )
        .await
    }
    pub async fn unlink_thread_resource(
        &self,
        id: &str,
        resource: &owlagent_protocol::LinkResource,
    ) -> Result<()> {
        submit(
            self.endpoint(Method::DELETE, &["threads", id, "links"])?
                .json(resource),
        )
        .await
    }
    pub async fn cancel_side_request(&self, id: &str, turn_id: String) -> Result<()> {
        self.cancel_side_turn(
            id,
            owlagent_protocol::SideCancel {
                side_id: None,
                turn_id,
            },
        )
        .await
    }
    pub async fn cancel_side_turn(
        &self,
        id: &str,
        input: owlagent_protocol::SideCancel,
    ) -> Result<()> {
        submit(
            self.endpoint(Method::POST, &["threads", id, "side", "cancel"])?
                .json(&input),
        )
        .await
    }
    pub async fn delete_side(&self, id: &str) -> Result<()> {
        submit(self.endpoint(Method::DELETE, &["threads", id, "side"])?).await
    }
    pub async fn side(
        &self,
        id: &str,
        question: String,
    ) -> Result<impl futures_util::Stream<Item = Result<owlagent_protocol::SideEvent>> + use<>>
    {
        use futures_util::StreamExt;
        Ok(self
            .side_stream(
                id,
                owlagent_protocol::SidePrompt {
                    question,
                    side_id: None,
                    request_id: None,
                    acp_ancestry: None,
                },
            )
            .await?
            .filter(|item| {
                std::future::ready(!matches!(
                    item,
                    Ok(owlagent_protocol::SideEvent::Admission(_))
                ))
            }))
    }

    pub async fn side_stream(
        &self,
        id: &str,
        prompt: owlagent_protocol::SidePrompt,
    ) -> Result<impl futures_util::Stream<Item = Result<owlagent_protocol::SideEvent>> + use<>>
    {
        use futures_util::StreamExt;
        let body = self
            .endpoint(Method::POST, &["threads", id, "side"])?
            .timeout(std::time::Duration::from_mins(6))
            .json(&prompt)
            .send()
            .await?
            .error_for_status()?
            .bytes_stream();
        Ok(futures_util::stream::try_unfold(
            (Box::pin(body), Vec::<u8>::new()),
            |(mut body, mut buffer)| async move {
                loop {
                    while let Some(end) = buffer.iter().position(|byte| *byte == b'\n') {
                        let line: Vec<_> = buffer.drain(..=end).collect();
                        if let Some(data) = line.strip_prefix(b"data:") {
                            return Ok(Some((serde_json::from_slice(data)?, (body, buffer))));
                        }
                    }
                    ensure!(buffer.len() <= 128 * 1024, "side event exceeds size bound");
                    let Some(chunk) = body.next().await else {
                        ensure!(buffer.is_empty(), "truncated side event");
                        return Ok(None);
                    };
                    buffer.extend_from_slice(&chunk?);
                }
            },
        ))
    }
}
