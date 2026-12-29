//! Typed v1 requests. All methods propagate transport, HTTP status (including CAS
//! conflicts), and decoding errors. Never retry an uncertain write.
use super::Client;
use anyhow::{Result, ensure};
use owlagent_protocol::{
    Accounts, Approval, Callback, ConfigPatch, ConfigStatus, DisplayPage, DisplayWindow,
    EnvdStatus, HeadFence, KeyInput, Login, LoginChallenge, LoginStatus, MetadataPatch, Project,
    ResolveCwd, Run, Selectors, StartRun, Steer, SteeringReceipt, Thread,
};
use reqwest::{Method, RequestBuilder, Url};
use serde::de::DeserializeOwned;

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
    pub async fn resolve_cwd(&self, cwd: &str) -> Result<Option<Project>> {
        read(
            self.endpoint(Method::POST, &["projects", "resolve-cwd"])?
                .json(&ResolveCwd { cwd: cwd.into() }),
        )
        .await
    }
    pub async fn selectors(&self) -> Result<Selectors> {
        read(self.endpoint(Method::GET, &["selectors"])?).await
    }
    pub async fn config_status(&self) -> Result<ConfigStatus> {
        read(self.endpoint(Method::GET, &["config", "status"])?).await
    }
    pub async fn thread(&self, id: &str) -> Result<Thread> {
        read(self.endpoint(Method::GET, &["threads", id])?).await
    }
    pub async fn delete(&self, thread: &Thread) -> Result<()> {
        submit(
            self.endpoint(Method::DELETE, &["threads", &thread.thread_id])?
                .query(&[("expected_metadata_version", thread.metadata_version)]),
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
    pub async fn fork(&self, thread: &Thread) -> Result<Thread> {
        self.fenced(thread, "fork").await
    }
    pub async fn clear_context(&self, thread: &Thread) -> Result<Thread> {
        self.fenced(thread, "clear-context").await
    }
    async fn fenced(&self, thread: &Thread, op: &str) -> Result<Thread> {
        read(
            self.endpoint(Method::POST, &["threads", &thread.thread_id, op])?
                .json(&HeadFence {
                    expected_cut_id: thread.selected_cut_id.clone(),
                    writer_epoch: thread.writer_epoch,
                }),
        )
        .await
    }
    pub async fn display(&self, id: &str, before: Option<u64>) -> Result<DisplayWindow> {
        read(
            self.endpoint(Method::GET, &["threads", id, "display"])?
                .query(&[("before", before)])
                .query(&[("view", "conversation")]),
        )
        .await
    }
    pub async fn context_percent(&self, id: &str) -> Result<Option<u64>> {
        let window: DisplayWindow = read(
            self.endpoint(Method::GET, &["threads", id, "display"])?
                .query(&[("view", "conversation"), ("limit", "1")]),
        )
        .await?;
        Ok(window.context_percent)
    }
    pub async fn display_page(&self, id: &str, digest: &str) -> Result<DisplayPage> {
        read(self.endpoint(Method::GET, &["threads", id, "display", "pages", digest])?).await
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
    pub async fn cancel(&self, run: &Run) -> Result<()> {
        submit(self.operation(run, "cancel")?).await
    }
    pub async fn approve(&self, run: &Run, approval: &Approval) -> Result<Run> {
        read(self.operation(run, "approvals")?.json(approval)).await
    }
    pub async fn accounts(&self) -> Result<Accounts> {
        read(self.endpoint(Method::GET, &["auth", "accounts"])?).await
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
    pub async fn envd_status(&self) -> Result<EnvdStatus> {
        read(self.endpoint(Method::GET, &["envd"])?).await
    }
    pub async fn envd_start(&self) -> Result<EnvdStatus> {
        read(self.endpoint(Method::POST, &["envd", "start"])?).await
    }
    pub async fn envd_stop(&self) -> Result<()> {
        submit(self.endpoint(Method::POST, &["envd", "stop"])?).await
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
