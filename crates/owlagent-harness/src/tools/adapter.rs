//! Bind an owned proposal to the normal validation, permission, and effect pipeline.
use super::{
    ToolCallContext,
    registration::{ToolResult, ValidatedInvocation},
};
use owlagent_core::{BoxFuture, Content, SafeFailure};
use serde_json::Value;
use std::sync::Arc;

/// An adapter cannot execute while validating. The driver retains the handler until dispatch.
pub trait ToolAdapter: Send + Sync + 'static {
    /// # Errors
    /// Reject invalid arguments before object materialization or execution.
    fn validate(&self, arguments: Value) -> Result<ValidatedInvocation, SafeFailure>;

    /// Optional, already bound Host transport. Its authority is rechecked by the driver.
    fn transport(&self) -> Option<ToolTransport> {
        None
    }
}

impl ValidatedInvocation {
    /// Retain an owned local handler. No authority, permit or receipt is supplied by the adapter.
    pub fn local(
        effective: Value,
        invoke: impl FnOnce(ToolCallContext) -> BoxFuture<'static, Result<Vec<Content>, SafeFailure>>
        + Send
        + 'static,
    ) -> Self {
        Self::handler(effective, move |context| {
            Box::pin(async move {
                match invoke(context).await {
                    Ok(content) => ToolResult::Succeeded(Ok(content)),
                    Err(error) => ToolResult::Failed(error),
                }
            })
        })
    }

    pub(crate) fn handler(
        effective: Value,
        invoke: impl FnOnce(ToolCallContext) -> BoxFuture<'static, ToolResult> + Send + 'static,
    ) -> Self {
        Self {
            bind: Some(Box::new(move |_| Ok(Box::new(invoke)))),
            ..Self::operands(effective)
        }
    }

    pub(crate) fn operands(effective: Value) -> Self {
        Self {
            effective,
            references: Vec::new(),
            bind: None,
            #[cfg(feature = "browser")]
            browser: None,
        }
    }
}

/// Host-owned transport leases are opaque. Passing a declaration or changing presentation
/// cannot mint a browser session, an MCP association or an Environment action.
#[derive(Clone)]
pub struct ToolTransport(pub(crate) Arc<Transport>);
#[derive(Clone)]
pub(crate) enum Transport {
    #[cfg(feature = "mcp")]
    Mcp(Arc<crate::mcp::Registration>),
    #[cfg(feature = "codeact")]
    CodeAct(crate::capability::codeact::Registration),
    #[cfg(feature = "browser")]
    Browser(crate::capability::browser::BrowserRegistration),
    #[cfg(feature = "realtime")]
    LiveOverlay,
    ObjectImport(crate::capability::objects::ObjectImport),
    Accessibility {
        facet: crate::environment::accessibility::Facet,
        coordinates: crate::environment::desktop::CoordinateSpace,
    },
    Environment {
        action: crate::environment::Action,
        shell_review: Option<Arc<crate::environment::ShellReviewProjection>>,
        coordinates: Option<crate::environment::desktop::CoordinateSpace>,
    },
}

impl ToolAdapter for Transport {
    fn transport(&self) -> Option<ToolTransport> {
        Some(ToolTransport(Arc::new(self.clone())))
    }
    fn validate(&self, arguments: Value) -> Result<ValidatedInvocation, SafeFailure> {
        if let Self::ObjectImport(import) = self {
            return import.validate(arguments);
        }
        #[cfg(feature = "mcp")]
        if let Self::Mcp(registration) = self {
            return registration.validate(arguments);
        }
        #[cfg(feature = "browser")]
        if let Self::Browser(registration) = self {
            registration
                .kind
                .validate(&arguments)
                .map_err(crate::capability::browser::browser_failure)?;
        }
        Ok(ValidatedInvocation::operands(arguments))
    }
}

impl super::registration::RegisteredTool {
    fn transport(&self) -> Option<&Transport> {
        self.transport.as_ref().map(|t| t.0.as_ref())
    }
    pub(crate) fn is_handler(&self) -> bool {
        self.is_local() && self.transport.is_none()
    }
    pub(crate) fn is_live_overlay(&self) -> bool {
        match self.transport() {
            #[cfg(feature = "realtime")]
            Some(Transport::LiveOverlay) => true,
            _ => false,
        }
    }
    #[cfg(feature = "mcp")]
    pub(crate) fn mcp(&self) -> Option<&Arc<crate::mcp::Registration>> {
        if let Some(Transport::Mcp(tool)) = self.transport() {
            Some(tool)
        } else {
            None
        }
    }
    #[cfg(feature = "codeact")]
    pub(crate) fn codeact_runner(&self) -> Option<&crate::capability::codeact::Registration> {
        if let Some(Transport::CodeAct(tool)) = self.transport() {
            Some(tool)
        } else {
            None
        }
    }
    pub(crate) fn risk_hint(&self) -> Option<super::Risk> {
        match self.transport() {
            #[cfg(feature = "mcp")]
            Some(Transport::Mcp(tool)) => tool.risk,
            _ => None,
        }
    }
    #[cfg(feature = "codeact")]
    pub(crate) fn codeact_eligible(&self) -> bool {
        #[cfg(feature = "mcp")]
        let inline_mcp = self.mcp().is_some() && self.declaration.release_after.is_none();
        #[cfg(not(feature = "mcp"))]
        let inline_mcp = false;
        self.declaration.codeact == crate::capability::codeact::CodeActToolPolicy::Inline
            && !self.declaration.defer
            && self.dependencies.is_none()
            && !matches!(self.declaration.ordering, super::OrderingPolicy::Control)
            && (self.is_handler()
                || self.environment_action().is_some()
                || self.accessibility_facet().is_some()
                || self.is_browser()
                || self.is_live_overlay()
                || inline_mcp)
    }
    pub(crate) fn is_browser(&self) -> bool {
        match self.transport() {
            #[cfg(feature = "browser")]
            Some(Transport::Browser(_)) => true,
            _ => false,
        }
    }
    #[cfg(feature = "browser")]
    pub(crate) fn browser(&self) -> Option<&crate::capability::browser::BrowserRegistration> {
        if let Some(Transport::Browser(tool)) = self.transport() {
            Some(tool)
        } else {
            None
        }
    }
    pub(crate) fn object_import(&self) -> Option<&crate::capability::objects::ObjectImport> {
        if let Some(Transport::ObjectImport(import)) = self.transport() {
            Some(import)
        } else {
            None
        }
    }
    pub(crate) fn accessibility_facet(&self) -> Option<crate::environment::accessibility::Facet> {
        if let Some(Transport::Accessibility { facet, .. }) = self.transport() {
            Some(*facet)
        } else {
            None
        }
    }
    pub(crate) fn environment_action(&self) -> Option<crate::environment::Action> {
        if let Some(Transport::Environment { action, .. }) = self.transport() {
            Some(*action)
        } else {
            None
        }
    }
    pub(crate) fn computer_coordinates(
        &self,
    ) -> Option<crate::environment::desktop::CoordinateSpace> {
        match self.transport() {
            Some(Transport::Accessibility { coordinates, .. }) => Some(*coordinates),
            Some(Transport::Environment { coordinates, .. }) => *coordinates,
            _ => None,
        }
    }
    pub(crate) fn shell_review(&self) -> Option<&crate::environment::ShellReviewProjection> {
        if let Some(Transport::Environment { shell_review, .. }) = self.transport() {
            shell_review.as_deref()
        } else {
            None
        }
    }
}
