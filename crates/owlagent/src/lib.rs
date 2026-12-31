//! Facade for the OwlAgent SDK and process-local harness.
//!
//! `browser` enables Host-scoped CDP tools; add `envd-client` to bridge an accepted Envd
//! CDP tunnel. `envd-client` also enables the Envd environment execution source. `docker`
//! and `e2b` enable their respective fixed-target execution sources.
//!
//! The default build includes the core, model, storage, and Harness crates. `oauth` adds
//! model authentication; `mem0` adds a record-memory adapter. `mcp`, `codeact`, and `acp`
//! select separate tool and delegation boundaries; `otel` exposes Host-bound telemetry.
//!
//! `realtime` enables duplex model sessions and Live Desktop. `stream-protocol` exposes
//! the AG-UI observer and detached display folding, with extra projections when `realtime`
//! or `acp` is also enabled. `full` selects these integrations, the execution sources,
//! and browser tools. Select `prices` (bundled catalog), `prices-refresh` (explicit HTTP
//! refresh), and `testing` (deterministic model and Harness fixtures) separately.

// Owning namespaces retain the complete specialized APIs.
pub use owlagent_core as core;
#[cfg(feature = "envd-client")]
pub use owlagent_envd_client as envd_client;
pub use owlagent_harness as harness;
pub use owlagent_model as model;
#[cfg(feature = "prices")]
pub use owlagent_prices as prices;
pub use owlagent_storage as storage;
#[cfg(feature = "stream-protocol")]
pub use owlagent_stream_protocol as stream_protocol;

// Canonical messages, identities and measurement.
pub use owlagent_core::{
    BoxFuture, CallDisposition, CallKey, Content, ContextBreakdown, ContextGroup,
    ContextGroupUsage, ContextItemUsage, ContextMeasurementMethod, ContextOccurrence,
    ContextTextKind, ErrorKind, ExecutionId, HistoryScope, LineageId, Message, ReasoningTextKind,
    RequestPart, ResponsePart, RunId, SafeFailure, ThreadId, UnmeasuredMedia, Usage,
};

// Agent composition, Run bindings and background work.
pub use owlagent_harness::{
    Agent, AgentBuilder, AgentDefinition, RunEvent, RunInput, RunResult, RunStream,
    composition::{
        BuildError, Correction, OutputCandidate, OutputContract, OutputIssue, OutputSchema,
    },
    run::{
        BindContext, CheckpointBinding, CompactionBinding, CompactionOperator, CompactionTarget,
        ContextBlock, ContextBudget, ContextContribution, ContextPosition, ContextRecoveryOptions,
        ContextRetention, EmbeddedHost, EnvironmentSkillSource, InstructionBlock,
        InstructionPlacement, IntoOutputError, ManualCompaction, ModelRecoveryPolicy,
        ModelSettingsPatch, OmittedMediaKind, PublicResultPart, RequestContext, RunAuthority,
        RunBindings, RunBuilder, RunDisposition, RunIdentity, RunLimits, RunOverrides,
        RunResultView, RunUse, SettledTextPrefix, StepFacts, TextReplayBindings, TextReplayResult,
    },
    subagents::{
        ExecutionInfo, ExecutionPage, Info, Query, SubagentOperator, SubagentWaitMode, WaitRequest,
    },
};

// Capabilities, hooks, and SDK-defined opt-in policies.
pub use owlagent_harness::capability::{
    ApprovedCall, ArgumentsDraft, AttemptProjection, Binding, BoundCapability, Call, Capability,
    CapabilityId, CapabilityMessage, CapabilityRequirements, CapabilitySink, CapabilityState,
    Completion, DriverAction, HistoryPatch, HookFuture, HookPhase, Hooks, MessageProjection,
    Namespace, Next, Ordering, OutputCall, OutputDraft, OutputHookFuture, Position, PrefixFold,
    RequestView, ResourceRequirement, RunDraft, RunFact, RunView, Services, StateCodec,
    StateEnvelopeError, StepDraft, StepSummary, SurfaceTarget, SurfaceView, TextEdit,
    TypedCapabilityInput, WriterFence,
    builtin::{
        DetectLoopsCapability, DocumentConverter, DocumentFormat, DocumentsCapability,
        FileContextCapability, HandoffCapability, LoopAction, NativeImageGenerationCapability,
        RuntimeContextCapability, RuntimeMetadata, SkillRule, SkillTrigger, SkillsCapability,
        StructuredOutputAutoToolChoiceCapability, ToolDiscoveryCapability, WebCapability,
        WorkingStateCapability, WorkspaceOutlineCapability,
    },
    file_memory::{
        FileMemoryMount, FileMemoryMounts, FileMemoryProjection, FileMemoryReply, FileMemorySession,
    },
    media::{FileUnderstandingPolicy, NativeImageSaver, NativeImageStatus},
};
pub use owlagent_harness::{
    run::{
        SkillAccess, SkillContent, SkillLimits, SkillMetadata, SkillRef, SkillRevision, SkillSource,
    },
    web::{SearchHit, WebProvider, WebRequest},
};

// Tool registration, presentation, review and owned execution.
#[cfg(feature = "mcp")]
pub use owlagent_harness::mcp::{
    HttpBinding, McpAppClient, McpAppToolCapture, McpBinding, McpCapability, McpHost, McpIdentity,
    McpLimits, McpOnError, McpProtocol, McpRunInput, McpToolPolicy, McpTransport, McpUse,
    StdioBinding,
};
#[cfg(feature = "acp")]
pub use owlagent_harness::subagents::acp::{
    AuthMethod, ConfigValue, ForkOutcome, SessionFork, SessionSetup,
};
pub use owlagent_harness::{
    environment::{
        Environment, EnvironmentBinding, EnvironmentCapability, EnvironmentFileRef,
        EnvironmentMount, EnvironmentSession, EnvironmentSource, FilesystemScope, MountCatalog,
        MountId, ReadScope, Selector,
        direct_local::{
            LocalEnvironmentSource, ProtectedFilesGuard, protect_local_dirs, protect_local_files,
        },
    },
    tools::{
        ApprovalDecision, BlobBackedExecutionRecordStore, BoundToolset, DefinitionAuthority,
        ExecutionAction, ExecutionAuthorizer, ExecutionRecordHead, ExecutionRecordPointer,
        ExecutionRecordStore, ExternalContractResolver, InMemoryExecutionRecordStore,
        IntoToolOutput, Inventory, Json, LocalExecutionLimits, LocalExecutionSummary,
        LocalToolExecutionRuntime, ModelToolReviewer, PermissionMode, ReviewRequest, TargetHandle,
        Tool, ToolAdapter, ToolCallContext, ToolDeclaration, ToolExecutionCapability,
        ToolExecutionRuntime, ToolGroup, ToolPresentation, ToolReviewer, ToolSource, ToolTransport,
        Toolset, ToolsetLayer, ValidatedInvocation,
        collect_host_toolset_instructions_from_declarations,
    },
};

#[cfg(feature = "browser")]
pub use owlagent_harness::browser::{BrowserScopeSnapshot, HandbackNotice, HandbackRegistration};

// Models, provider adapters and recovery policy.
#[cfg(feature = "realtime")]
pub use owlagent_harness::{
    realtime::{
        DesktopController, DesktopError, DesktopMode, LiveDesktopConfig, LiveHandle, LiveOutput,
        LiveSession, ObservedDesktopFrame,
    },
    run::LiveRunBuilder,
};
pub use owlagent_model::{
    CancellationToken, InstructionStability, Model, ModelBinding, ModelProfile, ReasoningMode,
    RecoveryProposal, Strictness, ToolChoice, ToolDefinition,
    adapters::{
        anthropic::AnthropicMessages,
        google::GoogleGenerateContent,
        openai::{OpenAiChatCompletions, OpenAiResponses, PromptCacheKeyPolicy},
    },
};
#[cfg(feature = "realtime")]
pub use owlagent_model::{
    adapters::{
        google::realtime::{GoogleRealtime, GoogleRealtimeOptions},
        openai::realtime::OpenAiRealtime,
    },
    realtime::{
        InputReceipt, LiveCall, OutputMode, OutputPart, Playback, RealtimeAudioFormat,
        RealtimeBinding, RealtimeClose, RealtimeConfig, RealtimeEvent, RealtimeHandle,
        RealtimeHistory, RealtimeHistoryRole, RealtimeHistoryTurn, RealtimeInput, RealtimeModel,
        RealtimeResultImage, RealtimeSession, RealtimeToolResult, RealtimeTransportReset,
        RealtimeTruncation, ReconnectPolicy, ResponseEnd, ResponseOutcome, ResultDelivery,
        ResultSend,
    },
};

#[cfg(feature = "oauth")]
pub use owlagent_model::oauth::{
    AccessGrantSource, RotationOwner,
    codex::{CodexAdditionalRateLimit, CodexQuotaWindow, CodexRateLimit, CodexUsage},
    copilot::{CopilotQuota, CopilotUsage},
};

// Persistence, observation and optional integrations.
#[cfg(feature = "envd-client")]
pub use owlagent_envd_client::{
    EgressDestinations, EgressSecret, EgressSecretStatus, EgressStatus, EgressUpdateParams,
    session::{Device, DeviceIdentity, SessionError},
};
#[cfg(feature = "prices-refresh")]
pub use owlagent_prices::PriceCache;
#[cfg(feature = "prices")]
pub use owlagent_prices::bundled as bundled_prices;
pub use owlagent_storage::{
    reference::{InMemoryStateBlobStore, LocalDirStateBlobStore},
    state::StateBlobStore,
};
#[cfg(feature = "stream-protocol")]
pub use owlagent_stream_protocol::{
    AguiEventProcessor, AguiObserver,
    display::{
        ContentAvailability, DisplayContinuation, DisplayFold, DisplayIdentity, DisplaySnapshot,
        FrameCorrelation, FramePosition, PagedDisplaySnapshot, ResumeExpected, SealedDisplayPage,
    },
};

#[cfg(test)]
mod tests {
    // `Into` could accept conversions between different types; this only accepts identity.
    trait Same<T: ?Sized> {}
    impl<T: ?Sized> Same<T> for T {}

    fn same<Direct: ?Sized, Facade: ?Sized + Same<Direct>>() {}

    #[test]
    fn public_integration_types_match_their_owners() {
        same::<super::ModelRecoveryPolicy, owlagent_harness::run::ModelRecoveryPolicy>();
        #[cfg(feature = "mcp")]
        {
            same::<super::McpIdentity, owlagent_harness::mcp::McpIdentity>();
            same::<super::McpUse<'static>, owlagent_harness::mcp::McpUse<'static>>();
            same::<super::McpLimits, owlagent_harness::mcp::McpLimits>();
            same::<super::HttpBinding, owlagent_harness::mcp::HttpBinding>();
            same::<super::StdioBinding, owlagent_harness::mcp::StdioBinding>();
        }
        #[cfg(feature = "realtime")]
        {
            same::<super::LiveSession<String>, owlagent_harness::realtime::LiveSession<String>>();
            same::<super::LiveHandle, owlagent_harness::realtime::LiveHandle>();
            same::<super::LiveOutput, owlagent_harness::realtime::LiveOutput>();
            same::<super::LiveDesktopConfig, owlagent_harness::realtime::LiveDesktopConfig>();
            same::<super::DesktopMode, owlagent_harness::realtime::DesktopMode>();
            same::<super::DesktopController, owlagent_harness::realtime::DesktopController>();
        }
        #[cfg(feature = "stream-protocol")]
        {
            same::<super::DisplayIdentity, owlagent_stream_protocol::display::DisplayIdentity>();
            same::<
                super::ResumeExpected<'static>,
                owlagent_stream_protocol::display::ResumeExpected<'static>,
            >();
            same::<super::FramePosition, owlagent_stream_protocol::display::FramePosition>();
            same::<super::FrameCorrelation, owlagent_stream_protocol::display::FrameCorrelation>();
            same::<
                super::ContentAvailability,
                owlagent_stream_protocol::display::ContentAvailability,
            >();
        }
    }

    #[test]
    fn root_api_preserves_the_owning_type_ids() {
        fn same_type_id<A: ?Sized + 'static, B: ?Sized + 'static>() {
            assert_eq!(std::any::TypeId::of::<A>(), std::any::TypeId::of::<B>());
        }
        use owlagent_harness as harness;
        use owlagent_model as model;
        same_type_id::<super::Agent, harness::Agent>();
        same_type_id::<super::AgentBuilder, harness::AgentBuilder>();
        same_type_id::<super::AgentDefinition, harness::AgentDefinition>();
        same_type_id::<super::BuildError, harness::composition::BuildError>();
        same_type_id::<super::Tool<()>, harness::tools::Tool<()>>();
        same_type_id::<super::Toolset<()>, harness::tools::Toolset<()>>();
        same_type_id::<super::ToolCallContext, harness::tools::ToolCallContext>();
        same_type_id::<super::Json<()>, harness::tools::Json<()>>();
        same_type_id::<super::EmbeddedHost<'static>, harness::run::EmbeddedHost<'static>>();
        same_type_id::<super::RunInput, harness::RunInput>();
        same_type_id::<super::RunBuilder<(), String>, harness::run::RunBuilder<(), String>>();
        same_type_id::<super::RunBindings<'static>, harness::run::RunBindings<'static>>();
        same_type_id::<super::IntoOutputError<String>, harness::run::IntoOutputError<String>>();
        same_type_id::<super::CheckpointBinding, harness::run::CheckpointBinding>();
        same_type_id::<super::RunResult<String>, harness::RunResult<String>>();
        same_type_id::<super::RunEvent<String>, harness::RunEvent<String>>();
        same_type_id::<super::RunStream<String>, harness::RunStream<String>>();
        same_type_id::<super::Content, owlagent_core::Content>();
        same_type_id::<super::ReasoningTextKind, owlagent_core::ReasoningTextKind>();
        same_type_id::<super::UnmeasuredMedia, owlagent_core::UnmeasuredMedia>();
        same_type_id::<super::ContextItemUsage, owlagent_core::ContextItemUsage>();
        same_type_id::<super::ContextGroupUsage, owlagent_core::ContextGroupUsage>();
        same_type_id::<super::Usage, owlagent_core::Usage>();
        same_type_id::<super::SafeFailure, owlagent_core::SafeFailure>();
        same_type_id::<dyn super::Model, dyn model::Model>();
        same_type_id::<super::ModelBinding<'static>, model::ModelBinding<'static>>();
        same_type_id::<super::CancellationToken, model::CancellationToken>();
        same_type_id::<super::OpenAiResponses, model::adapters::openai::OpenAiResponses>();
        same_type_id::<super::OpenAiChatCompletions, model::adapters::openai::OpenAiChatCompletions>(
        );
        same_type_id::<super::AnthropicMessages, model::adapters::anthropic::AnthropicMessages>();
        same_type_id::<super::GoogleGenerateContent, model::adapters::google::GoogleGenerateContent>(
        );
        #[cfg(feature = "realtime")]
        {
            same_type_id::<super::OpenAiRealtime, model::adapters::openai::realtime::OpenAiRealtime>(
            );
            same_type_id::<
                super::LiveRunBuilder<(), String>,
                harness::run::LiveRunBuilder<(), String>,
            >();
        }
        #[cfg(feature = "prices-refresh")]
        same_type_id::<super::PriceCache, owlagent_prices::PriceCache>();
    }

    #[test]
    fn reexports_owning_crate_types_without_wrappers() {
        same::<owlagent_model::ModelProfile, super::model::ModelProfile>();
        same::<owlagent_harness::Agent<(), String>, super::harness::Agent<(), String>>();
        same::<
            owlagent_storage::reference::InMemoryStateBlobStore,
            super::storage::reference::InMemoryStateBlobStore,
        >();
        #[cfg(feature = "envd-client")]
        same::<owlagent_envd_client::session::Device, super::envd_client::session::Device>();
        #[cfg(feature = "stream-protocol")]
        {
            same::<owlagent_stream_protocol::AguiObserver, super::stream_protocol::AguiObserver>();
            same::<
                owlagent_stream_protocol::display::DisplayFold,
                super::stream_protocol::display::DisplayFold,
            >();
        }
        #[cfg(feature = "prices")]
        same::<owlagent_prices::GenAiPricesCatalog, super::prices::GenAiPricesCatalog>();
        #[cfg(feature = "mem0")]
        same::<
            owlagent_storage::memory::mem0::Mem0RecordStore,
            super::storage::memory::mem0::Mem0RecordStore,
        >();
        #[cfg(feature = "docker")]
        same::<
            owlagent_harness::environment::docker::DockerEnvironmentSource,
            super::harness::environment::docker::DockerEnvironmentSource,
        >();
        #[cfg(feature = "e2b")]
        same::<
            owlagent_harness::environment::e2b::E2bEnvironmentSource,
            super::harness::environment::e2b::E2bEnvironmentSource,
        >();
        #[cfg(feature = "mcp")]
        same::<owlagent_harness::mcp::HttpBinding, super::harness::mcp::HttpBinding>();
        #[cfg(feature = "codeact")]
        same::<
            dyn owlagent_harness::capability::CodeActRuntime,
            dyn super::harness::capability::CodeActRuntime,
        >();
        #[cfg(feature = "acp")]
        same::<owlagent_harness::subagents::acp::Client, super::harness::subagents::acp::Client>();
        #[cfg(feature = "otel")]
        same::<owlagent_harness::otel::OtelConfig, super::harness::otel::OtelConfig>();
        #[cfg(feature = "testing")]
        {
            same::<owlagent_model::testing::ScriptedModel, super::model::testing::ScriptedModel>();
            same::<owlagent_harness::testing::TestHost, super::harness::testing::TestHost>();
        }
    }

    #[test]
    fn exposes_shared_identifiers() {
        let thread: owlagent_core::ThreadId = super::core::ThreadId::new("thread-local");
        assert_eq!(thread.as_str(), "thread-local");
    }

    #[cfg(feature = "prices")]
    #[test]
    fn prices_use_the_core_catalog() {
        let _: std::sync::Arc<dyn super::core::CostCatalog> = super::prices::bundled();
    }

    #[cfg(feature = "prices-refresh")]
    #[tokio::test]
    async fn prices_refresh_exposes_a_host_owned_cache() {
        let cache = super::prices::PriceCache::builder().open().await.unwrap();
        assert_eq!(
            cache.handle().current().source_kind,
            super::prices::PriceSourceKind::Bundled
        );
    }

    #[cfg(feature = "oauth")]
    #[test]
    fn oauth_feature_exposes_the_same_model_types() {
        assert_eq!(
            std::any::TypeId::of::<super::model::oauth::OAuthSource>(),
            std::any::TypeId::of::<owlagent_model::oauth::OAuthSource>(),
        );
    }

    #[cfg(feature = "realtime")]
    #[test]
    fn realtime_feature_exposes_the_same_model_types() {
        assert_eq!(
            std::any::TypeId::of::<super::model::realtime::RealtimeSession>(),
            std::any::TypeId::of::<owlagent_model::realtime::RealtimeSession>(),
        );
    }

    #[cfg(feature = "envd-client")]
    #[test]
    fn envd_feature_exposes_the_same_protocol_at_both_boundaries() {
        fn assert_execution_source<S: super::harness::environment::EnvironmentSource>() {}
        assert_execution_source::<super::harness::environment::envd::EnvdEnvironmentSource>();
        assert_eq!(
            super::envd_client::EIP_VERSION,
            super::harness::environment::envd::client::EIP_VERSION
        );
    }

    #[cfg(feature = "browser")]
    #[test]
    fn browser_feature_preserves_runtime_identity() {
        assert_eq!(
            std::any::TypeId::of::<super::harness::browser::BrowserRuntime>(),
            std::any::TypeId::of::<owlagent_harness::browser::BrowserRuntime>(),
        );
    }

    #[cfg(all(feature = "browser", feature = "envd-client"))]
    #[test]
    fn browser_and_envd_share_the_same_browser_source() {
        let _: fn(
            super::envd_client::tunnel::BrowserSlot,
            Option<super::envd_client::tunnel::BrowserMode>,
        ) -> owlagent_harness::browser::EnvdBrowserSource =
            super::harness::browser::EnvdBrowserSource::new;
    }

    #[cfg(feature = "otel")]
    #[test]
    fn otel_forwards_the_harness_configuration_and_api() {
        let config = super::harness::otel::OtelConfig::default();
        let _: owlagent_harness::otel::OtelConfig = config;
        let _: owlagent_harness::otel::api::Context = super::harness::otel::api::Context::new();
    }

    #[cfg(feature = "realtime")]
    #[test]
    fn realtime_feature_enables_the_harness() {
        let _: owlagent_harness::realtime::LiveDesktopConfig =
            super::harness::realtime::LiveDesktopConfig::new(
                super::harness::realtime::DesktopMode::Guide,
            );
    }

    #[cfg(all(feature = "realtime", feature = "stream-protocol"))]
    #[test]
    fn stream_projection_uses_the_harness_snapshot_type() {
        let _: fn(&super::harness::realtime::OverlaySnapshot) -> _ =
            super::stream_protocol::overlay_custom_event;
    }

    #[cfg(all(feature = "acp", feature = "stream-protocol"))]
    #[test]
    fn acp_projection_uses_the_harness_observation_type() {
        let _: fn(
            &mut super::stream_protocol::acp::AcpRunStream,
            &super::harness::subagents::acp::Observation,
        ) -> _ = super::stream_protocol::acp::AcpRunStream::observe;
    }

    #[cfg(feature = "stream-protocol")]
    #[test]
    fn stream_feature_exposes_detached_display() {
        let _: fn(
            super::stream_protocol::display::DisplayIdentity,
        ) -> owlagent_stream_protocol::display::DisplayFold =
            super::stream_protocol::display::DisplayFold::new;
    }
}
