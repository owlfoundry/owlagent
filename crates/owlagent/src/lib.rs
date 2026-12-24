//! Facade for the OwlAgent SDK and process-local harness.
//!
//! The `stream-protocol` and `envd-client` features expose optional boundaries.
//! The `docker` and `e2b` features enable native fixed-target execution through `harness`.
//! The `full` feature includes all of these along with model OAuth and realtime support.

pub use owlagent_core as core;
#[cfg(feature = "envd-client")]
pub use owlagent_envd_client as envd_client;
pub use owlagent_harness as harness;
pub use owlagent_model as model;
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
        let _: fn(
            &super::harness::realtime::OverlaySnapshot,
        ) -> super::stream_protocol::OverlayCustomEvent<'_> =
            super::stream_protocol::overlay_custom_event;
    }

    #[cfg(feature = "stream-protocol")]
    #[test]
    fn stream_feature_exposes_custom_event_namespace() {
        assert_eq!(super::stream_protocol::CUSTOM_EVENT_PREFIX, "owlagent.");
    }
}
