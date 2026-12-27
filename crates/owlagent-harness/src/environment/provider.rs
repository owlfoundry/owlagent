use std::{collections::BTreeSet, sync::Arc, time::Duration};

use owlagent_core::BoxFuture;
use owlagent_core::OperationId;
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};

use crate::{checkpoint::PortableState, run::EgressPolicy};

use super::{
    DiscoveredProcess, EnvironmentError, FileRequest, FileResponse, PathStyle, ProcessControl,
    ProcessResult, Result, ShellRequest,
};

macro_rules! actions {
    ($($variant:ident => $name:literal),+; $($access:ident => $action:literal, $mode:ident $method:literal;)+) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
        pub enum Action {
            $(#[serde(rename = $name)] $variant),+,
            $(#[serde(rename = $action)] $access),+,

        }

        impl Action {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+, $(Self::$access),+];
            pub const ACCESSIBILITY: &'static [Self] = &[$(Self::$access),+];

            #[must_use]
            pub const fn accessibility_method(self) -> Option<&'static str> {
                match self { $(Self::$access => Some($method),)+ _ => None }
            }

            const fn accessibility_mutation(self) -> bool {
                match self { $(Self::$access => actions!(@mutation $mode),)+ _ => false }
            }

            #[cfg(feature = "envd")]
            pub(super) const fn accessibility_requirements(self) -> &'static [&'static str] {
                match self { $(Self::$access => actions!(@requirements $mode $method),)+ _ => &[] }
            }

            #[must_use]
            pub const fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name),+,
                    $(Self::$access => $action),+,

                }
            }
        }
    };
    (@mutation read) => { false };
    (@mutation write) => { true };
    (@requirements read $method:literal) => { &[$method] };
    (@requirements write $method:literal) => { &[$method, "receipt.get"] };
}

actions! {
    Stat => "file_stat", Read => "file_read", Stream => "file_stream", List => "file_list",
    Search => "file_search", Write => "file_write", Patch => "file_patch", Move => "file_move",
    Remove => "file_remove", CopySource => "file_copy_source", CopyDestination => "file_copy_destination",
    Shell => "shell_exec", Inspect => "process_inspect", Wait => "process_wait", Input => "process_input",
    Eof => "process_eof", Kill => "process_kill", Release => "process_release", Interrupt => "process_interrupt",
    Terminate => "process_terminate", Discover => "process_discover", PortInspect => "port_inspect", PortWait => "port_wait",
    ComputerDescribe => "computer_describe", ComputerObserve => "computer_observe", ComputerZoom => "computer_zoom",
    ComputerClick => "computer_click", ComputerMove => "computer_move", ComputerDrag => "computer_drag",
    ComputerScroll => "computer_scroll", ComputerTypeText => "computer_type_text", ComputerPressKeys => "computer_press_keys",
    ComputerReadClipboard => "computer_read_clipboard", ComputerWriteClipboard => "computer_write_clipboard";
    ComputerA11YDescribe => "computer_a11y_describe", read "computer.a11y_describe";
    ComputerA11YFind => "computer_a11y_find", read "computer.a11y_find";
    ComputerA11YInspect => "computer_a11y_inspect", read "computer.a11y_inspect";
    ComputerA11YRange => "computer_a11y_range", read "computer.a11y_range";
    ComputerA11YRangeRead => "computer_a11y_range_read", read "computer.a11y_range_read";
    ComputerA11YRead => "computer_a11y_read", read "computer.a11y_read";
    ComputerA11YRoots => "computer_a11y_roots", read "computer.a11y_roots";
    ComputerAtspiCaretSet => "computer_atspi_caret_set", write "computer.atspi_caret_set";
    ComputerAtspiComponentExtentsSet => "computer_atspi_component_extents_set", write "computer.atspi_component_extents_set";
    ComputerAtspiComponentPositionSet => "computer_atspi_component_position_set", write "computer.atspi_component_position_set";
    ComputerAtspiComponentSizeSet => "computer_atspi_component_size_set", write "computer.atspi_component_size_set";
    ComputerAtspiDoAction => "computer_atspi_do_action", write "computer.atspi_do_action";
    ComputerAtspiDocumentSelectionsSet => "computer_atspi_document_selections_set", write "computer.atspi_document_selections_set";
    ComputerAtspiFocus => "computer_atspi_focus", write "computer.atspi_focus";
    ComputerAtspiRangeScrollTo => "computer_atspi_range_scroll_to", write "computer.atspi_range_scroll_to";
    ComputerAtspiRangeScrollToPoint => "computer_atspi_range_scroll_to_point", write "computer.atspi_range_scroll_to_point";
    ComputerAtspiScrollTo => "computer_atspi_scroll_to", write "computer.atspi_scroll_to";
    ComputerAtspiScrollToPoint => "computer_atspi_scroll_to_point", write "computer.atspi_scroll_to_point";
    ComputerAtspiSelectionAddChild => "computer_atspi_selection_add_child", write "computer.atspi_selection_add_child";
    ComputerAtspiSelectionAll => "computer_atspi_selection_all", write "computer.atspi_selection_all";
    ComputerAtspiSelectionClear => "computer_atspi_selection_clear", write "computer.atspi_selection_clear";
    ComputerAtspiSelectionRemoveChild => "computer_atspi_selection_remove_child", write "computer.atspi_selection_remove_child";
    ComputerAtspiSelectionRemoveSelected => "computer_atspi_selection_remove_selected", write "computer.atspi_selection_remove_selected";
    ComputerAtspiTableColumnSelect => "computer_atspi_table_column_select", write "computer.atspi_table_column_select";
    ComputerAtspiTableColumnUnselect => "computer_atspi_table_column_unselect", write "computer.atspi_table_column_unselect";
    ComputerAtspiTableRowSelect => "computer_atspi_table_row_select", write "computer.atspi_table_row_select";
    ComputerAtspiTableRowUnselect => "computer_atspi_table_row_unselect", write "computer.atspi_table_row_unselect";
    ComputerAtspiTextContentsSet => "computer_atspi_text_contents_set", write "computer.atspi_text_contents_set";
    ComputerAtspiTextCopy => "computer_atspi_text_copy", write "computer.atspi_text_copy";
    ComputerAtspiTextCut => "computer_atspi_text_cut", write "computer.atspi_text_cut";
    ComputerAtspiTextDelete => "computer_atspi_text_delete", write "computer.atspi_text_delete";
    ComputerAtspiTextInsert => "computer_atspi_text_insert", write "computer.atspi_text_insert";
    ComputerAtspiTextPaste => "computer_atspi_text_paste", write "computer.atspi_text_paste";
    ComputerAtspiTextSelectionAdd => "computer_atspi_text_selection_add", write "computer.atspi_text_selection_add";
    ComputerAtspiTextSelectionRemove => "computer_atspi_text_selection_remove", write "computer.atspi_text_selection_remove";
    ComputerAtspiTextSelectionSet => "computer_atspi_text_selection_set", write "computer.atspi_text_selection_set";
    ComputerAtspiValueSet => "computer_atspi_value_set", write "computer.atspi_value_set";
    ComputerAxDisclosingSet => "computer_ax_disclosing_set", write "computer.ax_disclosing_set";
    ComputerAxExpandedSet => "computer_ax_expanded_set", write "computer.ax_expanded_set";
    ComputerAxFocus => "computer_ax_focus", write "computer.ax_focus";
    ComputerAxFocusedWindowSet => "computer_ax_focused_window_set", write "computer.ax_focused_window_set";
    ComputerAxMainSet => "computer_ax_main_set", write "computer.ax_main_set";
    ComputerAxMinimizedSet => "computer_ax_minimized_set", write "computer.ax_minimized_set";
    ComputerAxPerformAction => "computer_ax_perform_action", write "computer.ax_perform_action";
    ComputerAxPositionSet => "computer_ax_position_set", write "computer.ax_position_set";
    ComputerAxSelectedChildrenSet => "computer_ax_selected_children_set", write "computer.ax_selected_children_set";
    ComputerAxSelectedColumnsSet => "computer_ax_selected_columns_set", write "computer.ax_selected_columns_set";
    ComputerAxSelectedRowsSet => "computer_ax_selected_rows_set", write "computer.ax_selected_rows_set";
    ComputerAxSelectedSet => "computer_ax_selected_set", write "computer.ax_selected_set";
    ComputerAxSelectedTextSet => "computer_ax_selected_text_set", write "computer.ax_selected_text_set";
    ComputerAxSizeSet => "computer_ax_size_set", write "computer.ax_size_set";
    ComputerAxTextRangeSelect => "computer_ax_text_range_select", write "computer.ax_text_range_select";
    ComputerAxTextRangesSelect => "computer_ax_text_ranges_select", write "computer.ax_text_ranges_select";
    ComputerAxValueNumberSet => "computer_ax_value_number_set", write "computer.ax_value_number_set";
    ComputerAxValueStringSet => "computer_ax_value_string_set", write "computer.ax_value_string_set";
    ComputerAxVisibleTextRangeSet => "computer_ax_visible_text_range_set", write "computer.ax_visible_text_range_set";
    ComputerUiaCollapse => "computer_uia_collapse", write "computer.uia_collapse";
    ComputerUiaDockSet => "computer_uia_dock_set", write "computer.uia_dock_set";
    ComputerUiaExpand => "computer_uia_expand", write "computer.uia_expand";
    ComputerUiaFocus => "computer_uia_focus", write "computer.uia_focus";
    ComputerUiaInvoke => "computer_uia_invoke", write "computer.uia_invoke";
    ComputerUiaLegacyDefaultAction => "computer_uia_legacy_default_action", write "computer.uia_legacy_default_action";
    ComputerUiaLegacySelect => "computer_uia_legacy_select", write "computer.uia_legacy_select";
    ComputerUiaLegacyValueSet => "computer_uia_legacy_value_set", write "computer.uia_legacy_value_set";
    ComputerUiaRangeAddSelection => "computer_uia_range_add_selection", write "computer.uia_range_add_selection";
    ComputerUiaRangeRemoveSelection => "computer_uia_range_remove_selection", write "computer.uia_range_remove_selection";
    ComputerUiaRangeScrollIntoView => "computer_uia_range_scroll_into_view", write "computer.uia_range_scroll_into_view";
    ComputerUiaRangeSelect => "computer_uia_range_select", write "computer.uia_range_select";
    ComputerUiaRangeShowContextMenu => "computer_uia_range_show_context_menu", write "computer.uia_range_show_context_menu";
    ComputerUiaRangeValueSet => "computer_uia_range_value_set", write "computer.uia_range_value_set";
    ComputerUiaRealize => "computer_uia_realize", write "computer.uia_realize";
    ComputerUiaScrollAmount => "computer_uia_scroll_amount", write "computer.uia_scroll_amount";
    ComputerUiaScrollIntoView => "computer_uia_scroll_into_view", write "computer.uia_scroll_into_view";
    ComputerUiaScrollPercent => "computer_uia_scroll_percent", write "computer.uia_scroll_percent";
    ComputerUiaSelectionAdd => "computer_uia_selection_add", write "computer.uia_selection_add";
    ComputerUiaSelectionRemove => "computer_uia_selection_remove", write "computer.uia_selection_remove";
    ComputerUiaSelectionSelect => "computer_uia_selection_select", write "computer.uia_selection_select";
    ComputerUiaShowContextMenu => "computer_uia_show_context_menu", write "computer.uia_show_context_menu";
    ComputerUiaToggle => "computer_uia_toggle", write "computer.uia_toggle";
    ComputerUiaTransformMove => "computer_uia_transform_move", write "computer.uia_transform_move";
    ComputerUiaTransformResize => "computer_uia_transform_resize", write "computer.uia_transform_resize";
    ComputerUiaTransformRotate => "computer_uia_transform_rotate", write "computer.uia_transform_rotate";
    ComputerUiaTransformZoom => "computer_uia_transform_zoom", write "computer.uia_transform_zoom";
    ComputerUiaTransformZoomUnit => "computer_uia_transform_zoom_unit", write "computer.uia_transform_zoom_unit";
    ComputerUiaValueSet => "computer_uia_value_set", write "computer.uia_value_set";
    ComputerUiaViewSet => "computer_uia_view_set", write "computer.uia_view_set";
    ComputerUiaWindowClose => "computer_uia_window_close", write "computer.uia_window_close";
    ComputerUiaWindowStateSet => "computer_uia_window_state_set", write "computer.uia_window_state_set";
}

impl Action {
    pub const COMPUTER: &'static [Self] = &[
        Self::ComputerDescribe,
        Self::ComputerObserve,
        Self::ComputerZoom,
        Self::ComputerClick,
        Self::ComputerMove,
        Self::ComputerDrag,
        Self::ComputerScroll,
        Self::ComputerTypeText,
        Self::ComputerPressKeys,
        Self::ComputerReadClipboard,
        Self::ComputerWriteClipboard,
    ];

    #[must_use]
    pub fn is_computer(self) -> bool {
        Self::COMPUTER.contains(&self) || self.accessibility_method().is_some()
    }

    #[must_use]
    pub const fn is_computer_mutation(self) -> bool {
        matches!(
            self,
            Self::ComputerClick
                | Self::ComputerMove
                | Self::ComputerDrag
                | Self::ComputerScroll
                | Self::ComputerTypeText
                | Self::ComputerPressKeys
                | Self::ComputerWriteClipboard
        ) || self.accessibility_mutation()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetEvidence {
    pub namespace: String,
    pub target: String,
    pub generation: String,
}

impl TargetEvidence {
    pub(crate) fn valid(&self) -> bool {
        [&self.namespace, &self.target, &self.generation]
            .iter()
            .all(|v| !v.is_empty())
    }
}

/// The Host must independently authorize this exact binding. A generation is not a Host grant.
#[derive(Clone)]
pub struct EnvironmentBinding {
    pub target: TargetEvidence,
    pub configuration_revision: String,
    pub authority_revision: String,
    pub authority: Arc<EnvironmentAuthority>,
}

pub struct EnvironmentUse<'a> {
    pub action: Action,
    /// Absent while checking selection and action for a deferred path, before preparation.
    pub alias: &'a str,
    pub path: Option<&'a str>,
    pub cwd: Option<&'a str>,
    pub target: &'a TargetEvidence,
}

/// A synchronous Host check. Called outside catalog locks; authorize this exact action and target.
pub type EnvironmentAuthority = dyn for<'a> Fn(EnvironmentUse<'a>) -> bool + Send + Sync;

/// The configured descriptor is inert. The execution descriptor reports verified live features.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EnvironmentDescriptor {
    pub target: TargetEvidence,
    pub style: PathStyle,
    pub root: String,
    /// Canonical absolute in a live descriptor; empty only for an unknown inert default.
    pub cwd: String,
    pub actions: BTreeSet<Action>,
    pub shell_egress: EgressPolicy,
    pub hard_deadline: bool,
}

pub trait EnvironmentSource: Send + Sync {
    fn descriptor(&self) -> EnvironmentDescriptor;

    #[doc(hidden)]
    fn native_paths_pending(&self) -> bool {
        false
    }

    #[doc(hidden)]
    fn filesystem_scope(&self) -> super::FilesystemScope {
        super::FilesystemScope::Directory
    }

    /// Pure validation of already hydrated state, including whether absence is compatible.
    ///
    /// # Errors
    /// Reject version, target, binding or payload evidence this provider cannot restore.
    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> Result<()>;

    fn ensure_ready(
        &self,
        restored: Option<PortableState>,
        cancellation: CancellationToken,
    ) -> BoxFuture<'_, Result<Box<dyn EnvironmentConnector>>>;
}

pub trait EnvironmentConnector: Send + Sync {
    fn open(
        self: Box<Self>,
        cancellation: CancellationToken,
    ) -> BoxFuture<'static, Result<Box<dyn EnvironmentExecution>>>;
}

#[derive(Clone, Debug)]
pub struct PortRequest {
    pub port: u16,
    /// Optional provider-owned process identity, recovered from the pinned Run reference.
    pub process: Option<String>,
    pub wait: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PortObservation {
    pub port: u16,
    pub listening: bool,
    pub timed_out: bool,
}

/// The gate's original effect identity and a synchronous check for the next native effect.
#[derive(Clone, Copy)]
pub struct EffectContext<'a> {
    pub operation: &'a OperationId,
    pub authorized: &'a (dyn Fn() -> bool + Send + Sync),
}

pub(super) fn check_effect(
    cancel: &CancellationToken,
    authorized: &(dyn Fn() -> bool + Send + Sync),
) -> Result<()> {
    if cancel.is_cancelled() {
        Err(EnvironmentError::Cancelled)
    } else if !authorized() {
        Err(EnvironmentError::Denied)
    } else {
        Ok(())
    }
}

/// One fixed-target execution. Only the Harness owns close; calls use its captured leases.
pub trait EnvironmentExecution: Send + Sync {
    fn descriptor(&self) -> EnvironmentDescriptor;

    /// An opaque Host recovery reference, not a native selector or credential.
    fn effect_session(&self) -> Option<&str> {
        None
    }

    /// Synchronous detached state. A provider updates this snapshot as its state changes.
    ///
    /// # Errors
    /// Return a state error if a required portable snapshot cannot be exported.
    fn portable_state(&self) -> Result<Option<PortableState>> {
        Ok(None)
    }

    fn files(
        &self,
        _request: FileRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<FileResponse>> {
        unsupported()
    }

    fn shell(
        &self,
        _request: ShellRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        unsupported()
    }

    fn process(
        &self,
        _request: ProcessControl,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<ProcessResult>> {
        unsupported()
    }

    fn files_for<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        Box::pin(async move {
            check_effect(&cancel, effect.authorized)?;
            self.files(request, cancel).await
        })
    }

    /// Root-confined access for automatic context discovery, including on Host-scoped mounts.
    #[doc(hidden)]
    fn files_scoped<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        self.files_for(request, cancel, effect)
    }

    /// Owned equivalent of `files_for` for providers that dispatch on a blocking worker.
    #[doc(hidden)]
    fn files_for_owned<'a>(
        &'a self,
        request: FileRequest,
        cancel: CancellationToken,
        operation: &'a OperationId,
        authorized: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> BoxFuture<'a, Result<FileResponse>> {
        Box::pin(async move {
            self.files_for(
                request,
                cancel,
                EffectContext {
                    operation,
                    authorized: &*authorized,
                },
            )
            .await
        })
    }

    fn shell_for<'a>(
        &'a self,
        request: ShellRequest,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<ProcessResult>> {
        Box::pin(async move {
            check_effect(&cancel, effect.authorized)?;
            self.shell(request, cancel).await
        })
    }

    fn process_for<'a>(
        &'a self,
        request: ProcessControl,
        cancel: CancellationToken,
        effect: EffectContext<'a>,
    ) -> BoxFuture<'a, Result<ProcessResult>> {
        Box::pin(async move {
            check_effect(&cancel, effect.authorized)?;
            self.process(request, cancel).await
        })
    }

    fn discover_processes(
        &self,
        _limit: usize,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Vec<DiscoveredProcess>>> {
        unsupported()
    }

    fn inspect_port(
        &self,
        _request: PortRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<PortObservation>> {
        unsupported()
    }

    fn wait_port(
        &self,
        _request: PortRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<PortObservation>> {
        unsupported()
    }

    fn read_accessibility(
        &self,
        _request: super::AccessibilityRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        unsupported()
    }

    fn mutate_accessibility<'a>(
        &'a self,
        _request: super::AccessibilityRequest,
        _operation: &'a OperationId,
        _permit: super::desktop::InputPermit,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<super::AccessibilityMutationResult>> {
        unsupported()
    }

    fn describe_computer(
        &self,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<super::desktop::ComputerDescription>> {
        unsupported()
    }

    fn observe_computer<'a>(
        &'a self,
        _target_id: Option<&'a str>,
        _max_dimension: u16,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<super::desktop::ObservedComputer>> {
        unsupported()
    }

    fn zoom_computer<'a>(
        &'a self,
        _anchor: &'a super::desktop::ComputerAnchor,
        _region: super::desktop::Region,
        _max_dimension: u16,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<super::desktop::ComputerImage>> {
        unsupported()
    }

    /// Pointer input uses a provider-owned anchor; keyboard input does not have an anchor.
    fn input_computer<'a>(
        &'a self,
        _anchor: Option<&'a super::desktop::ComputerAnchor>,
        _input: &'a super::desktop::ComputerInput,
        _operation: &'a OperationId,
        _permit: super::desktop::InputPermit,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<super::desktop::ComputerActionResult>> {
        unsupported()
    }

    fn read_computer_clipboard(
        &self,
        _max_bytes: usize,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<super::desktop::ClipboardRead>> {
        unsupported()
    }

    fn write_computer_clipboard<'a>(
        &'a self,
        _text: &'a str,
        _operation: &'a OperationId,
        _permit: super::desktop::InputPermit,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<super::desktop::ComputerActionResult>> {
        unsupported()
    }

    #[cfg(feature = "realtime")]
    fn open_screen_stream<'a>(
        &'a self,
        _display: &'a str,
        _capture: super::desktop::ScreenCapture,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn super::desktop::ScreenStream>>> {
        unsupported()
    }

    /// Retire access and finish owned cleanup, without destroying a Host-managed target.
    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

fn unsupported<T>() -> BoxFuture<'static, Result<T>> {
    Box::pin(async { Err(EnvironmentError::Unsupported) })
}
