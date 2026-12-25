//! Facade for the OwlAgent SDK and process-local harness.
//!
//! `browser` enables Host-scoped CDP tools; add `envd-client` to bridge an accepted Envd
//! CDP tunnel. `envd-client` also enables the Envd environment execution source. `docker`
//! and `e2b` enable their respective fixed-target execution sources.
//!
//! `realtime` enables duplex model sessions and Live Desktop. Combine it with `stream-protocol`
//! for AG-UI `CUSTOM` desktop overlay projection. `stream-protocol` also exposes the AG-UI
//! observer and detached display folding. `full` adds model OAuth to the curated integrations.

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

#[cfg(test)]
mod tests {
    #[test]
    fn exposes_shared_identifiers() {
        let thread: owlagent_core::ThreadId = super::core::ThreadId::new("thread-local");
        assert_eq!(thread.as_str(), "thread-local");
    }

    #[cfg(feature = "prices")]
    #[test]
    fn prices_use_the_core_catalog() {
        let _: std::sync::Arc<super::core::PricingCatalog> = super::prices::bundled();
    }

    #[cfg(feature = "prices-refresh")]
    #[test]
    fn prices_refresh_exposes_a_host_owned_updater() {
        let updater =
            super::prices::PriceUpdater::new(super::prices::CompileOptions::default()).unwrap();
        assert_ne!(updater.handle().snapshot().catalog.rules(), []);
    }

    #[cfg(feature = "oauth")]
    #[test]
    fn oauth_feature_exposes_the_same_model_types() {
        assert_eq!(
            std::any::TypeId::of::<super::model::oauth::OAuthAuthSource>(),
            std::any::TypeId::of::<owlagent_model::oauth::OAuthAuthSource>(),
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
        assert_execution_source::<super::harness::environment::envd::Envd>();
        assert_eq!(
            super::envd_client::EIP_VERSION,
            super::harness::environment::envd::EIP_VERSION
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
            super::envd_client::tunnel::Browser,
            Option<super::envd_client::tunnel::BrowserMode>,
        ) -> owlagent_harness::browser::EnvdSource = super::harness::browser::EnvdSource::new;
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
