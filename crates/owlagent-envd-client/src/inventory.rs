//! Method and capability inventory pinned to the reviewed EIP v1 IDL.

use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scope {
    Device,
    Session,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayClass {
    LedgerExternal,
    ActiveOnly,
    TerminalEvidence,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admission {
    Ordinary,
    Control,
    Reconcile,
    Keepalive,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransferAction {
    Open,
    Close,
    Abort,
    Commit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    ServerToClient,
    ClientToServer,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MethodSpec {
    pub name: &'static str,
    pub rpc_name: &'static str,
    pub scope: Scope,
    pub error_family: &'static str,
    pub introduced: &'static str,
    pub kind: &'static str,
    pub params_type: &'static str,
    pub result_type: &'static str,
    pub replay_class: ReplayClass,
    pub admission: Admission,
    pub transfer: Option<(TransferAction, Direction)>,
}

macro_rules! method {
    ($wire:literal, $rpc:literal, $scope:ident, $error:literal, $intro:literal, $kind:literal,
     $params:literal, $result:literal, $replay:ident, $admit:ident, $transfer:expr) => {
        MethodSpec {
            name: $wire,
            rpc_name: $rpc,
            scope: Scope::$scope,
            error_family: $error,
            introduced: $intro,
            kind: $kind,
            params_type: $params,
            result_type: $result,
            replay_class: ReplayClass::$replay,
            admission: Admission::$admit,
            transfer: $transfer,
        }
    };
}

/// Generated from the pinned methods.json. Keep in wire-name order.
#[rustfmt::skip]
pub static METHODS: &[MethodSpec] = &[
    method!("browser.describe", "BrowserDescribe", Device, "resource", "1.0", "request_response", "BrowserDescribeParams", "BrowserState", LedgerExternal, Ordinary, None),
    method!("browser.open_cdp", "BrowserOpenCdp", Device, "resource", "1.0", "request_response", "BrowserOpenCdpParams", "BrowserState", LedgerExternal, Ordinary, None),
    method!("browser.open_resumable_cdp", "BrowserOpenResumableCdp", Device, "resource", "1.0", "request_response", "BrowserOpenResumableCdpParams", "BrowserState", LedgerExternal, Ordinary, None),
    method!("browser.prepare", "BrowserPrepare", Device, "resource", "1.0", "request_response", "BrowserPrepareParams", "BrowserState", LedgerExternal, Ordinary, None),
    method!("browser.stop", "BrowserStop", Device, "resource", "1.0", "request_response", "BrowserStopParams", "BrowserState", LedgerExternal, Ordinary, None),
    method!("computer.a11y_describe", "ComputerA11yDescribe", Session, "resource", "1.0", "request_response", "ComputerA11yDescribeParams", "AccessibilityDescription", ActiveOnly, Ordinary, None),
    method!("computer.a11y_find", "ComputerA11yFind", Session, "resource", "1.0", "request_response", "ComputerA11yFindParams", "AccessibilityTree", ActiveOnly, Ordinary, None),
    method!("computer.a11y_inspect", "ComputerA11yInspect", Session, "resource", "1.0", "request_response", "ComputerA11yInspectParams", "AccessibilityTree", ActiveOnly, Ordinary, None),
    method!("computer.a11y_range", "ComputerA11yRange", Session, "resource", "1.0", "request_response", "ComputerA11yRangeParams", "AccessibilityRangeResult", ActiveOnly, Ordinary, None),
    method!("computer.a11y_range_read", "ComputerA11yRangeRead", Session, "resource", "1.0", "request_response", "ComputerA11yRangeReadParams", "AccessibilityRangeResult", ActiveOnly, Ordinary, None),
    method!("computer.a11y_read", "ComputerA11yRead", Session, "resource", "1.0", "request_response", "ComputerA11yReadParams", "AccessibilityContent", ActiveOnly, Ordinary, None),
    method!("computer.a11y_roots", "ComputerA11yRoots", Session, "resource", "1.0", "request_response", "ComputerA11yRootsParams", "AccessibilityTree", ActiveOnly, Ordinary, None),
    method!("computer.atspi_caret_set", "ComputerAtspiCaretSet", Session, "resource", "1.0", "request_response", "ComputerAtspiCaretSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_component_extents_set", "ComputerAtspiComponentExtentsSet", Session, "resource", "1.0", "request_response", "ComputerAtspiComponentExtentsSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_component_position_set", "ComputerAtspiComponentPositionSet", Session, "resource", "1.0", "request_response", "ComputerAtspiComponentPositionSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_component_size_set", "ComputerAtspiComponentSizeSet", Session, "resource", "1.0", "request_response", "ComputerAtspiComponentSizeSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_do_action", "ComputerAtspiDoAction", Session, "resource", "1.0", "request_response", "ComputerAtspiDoActionParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_document_selections_set", "ComputerAtspiDocumentSelectionsSet", Session, "resource", "1.0", "request_response", "ComputerAtspiDocumentSelectionsSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_focus", "ComputerAtspiFocus", Session, "resource", "1.0", "request_response", "ComputerAtspiFocusParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_range_scroll_to", "ComputerAtspiRangeScrollTo", Session, "resource", "1.0", "request_response", "ComputerAtspiRangeScrollToParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_range_scroll_to_point", "ComputerAtspiRangeScrollToPoint", Session, "resource", "1.0", "request_response", "ComputerAtspiRangeScrollToPointParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_scroll_to", "ComputerAtspiScrollTo", Session, "resource", "1.0", "request_response", "ComputerAtspiScrollToParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_scroll_to_point", "ComputerAtspiScrollToPoint", Session, "resource", "1.0", "request_response", "ComputerAtspiScrollToPointParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_selection_add_child", "ComputerAtspiSelectionAddChild", Session, "resource", "1.0", "request_response", "ComputerAtspiSelectionAddChildParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_selection_all", "ComputerAtspiSelectionAll", Session, "resource", "1.0", "request_response", "ComputerAtspiSelectionAllParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_selection_clear", "ComputerAtspiSelectionClear", Session, "resource", "1.0", "request_response", "ComputerAtspiSelectionClearParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_selection_remove_child", "ComputerAtspiSelectionRemoveChild", Session, "resource", "1.0", "request_response", "ComputerAtspiSelectionRemoveChildParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_selection_remove_selected", "ComputerAtspiSelectionRemoveSelected", Session, "resource", "1.0", "request_response", "ComputerAtspiSelectionRemoveSelectedParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_table_column_select", "ComputerAtspiTableColumnSelect", Session, "resource", "1.0", "request_response", "ComputerAtspiTableColumnSelectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_table_column_unselect", "ComputerAtspiTableColumnUnselect", Session, "resource", "1.0", "request_response", "ComputerAtspiTableColumnUnselectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_table_row_select", "ComputerAtspiTableRowSelect", Session, "resource", "1.0", "request_response", "ComputerAtspiTableRowSelectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_table_row_unselect", "ComputerAtspiTableRowUnselect", Session, "resource", "1.0", "request_response", "ComputerAtspiTableRowUnselectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_contents_set", "ComputerAtspiTextContentsSet", Session, "resource", "1.0", "request_response", "ComputerAtspiTextContentsSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_copy", "ComputerAtspiTextCopy", Session, "resource", "1.0", "request_response", "ComputerAtspiTextCopyParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_cut", "ComputerAtspiTextCut", Session, "resource", "1.0", "request_response", "ComputerAtspiTextCutParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_delete", "ComputerAtspiTextDelete", Session, "resource", "1.0", "request_response", "ComputerAtspiTextDeleteParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_insert", "ComputerAtspiTextInsert", Session, "resource", "1.0", "request_response", "ComputerAtspiTextInsertParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_paste", "ComputerAtspiTextPaste", Session, "resource", "1.0", "request_response", "ComputerAtspiTextPasteParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_selection_add", "ComputerAtspiTextSelectionAdd", Session, "resource", "1.0", "request_response", "ComputerAtspiTextSelectionAddParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_selection_remove", "ComputerAtspiTextSelectionRemove", Session, "resource", "1.0", "request_response", "ComputerAtspiTextSelectionRemoveParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_text_selection_set", "ComputerAtspiTextSelectionSet", Session, "resource", "1.0", "request_response", "ComputerAtspiTextSelectionSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.atspi_value_set", "ComputerAtspiValueSet", Session, "resource", "1.0", "request_response", "ComputerAtspiValueSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_disclosing_set", "ComputerAXDisclosingSet", Session, "resource", "1.0", "request_response", "ComputerAXDisclosingSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_expanded_set", "ComputerAXExpandedSet", Session, "resource", "1.0", "request_response", "ComputerAXExpandedSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_focus", "ComputerAXFocus", Session, "resource", "1.0", "request_response", "ComputerAXFocusParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_focused_window_set", "ComputerAXFocusedWindowSet", Session, "resource", "1.0", "request_response", "ComputerAXFocusedWindowSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_main_set", "ComputerAXMainSet", Session, "resource", "1.0", "request_response", "ComputerAXMainSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_minimized_set", "ComputerAXMinimizedSet", Session, "resource", "1.0", "request_response", "ComputerAXMinimizedSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_perform_action", "ComputerAXPerformAction", Session, "resource", "1.0", "request_response", "ComputerAXPerformActionParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_position_set", "ComputerAXPositionSet", Session, "resource", "1.0", "request_response", "ComputerAXPositionSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_selected_children_set", "ComputerAXSelectedChildrenSet", Session, "resource", "1.0", "request_response", "ComputerAXSelectedChildrenSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_selected_columns_set", "ComputerAXSelectedColumnsSet", Session, "resource", "1.0", "request_response", "ComputerAXSelectedColumnsSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_selected_rows_set", "ComputerAXSelectedRowsSet", Session, "resource", "1.0", "request_response", "ComputerAXSelectedRowsSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_selected_set", "ComputerAXSelectedSet", Session, "resource", "1.0", "request_response", "ComputerAXSelectedSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_selected_text_set", "ComputerAXSelectedTextSet", Session, "resource", "1.0", "request_response", "ComputerAXSelectedTextSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_size_set", "ComputerAXSizeSet", Session, "resource", "1.0", "request_response", "ComputerAXSizeSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_text_range_select", "ComputerAXTextRangeSelect", Session, "resource", "1.0", "request_response", "ComputerAXTextRangeSelectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_text_ranges_select", "ComputerAXTextRangesSelect", Session, "resource", "1.0", "request_response", "ComputerAXTextRangesSelectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_value_number_set", "ComputerAXValueNumberSet", Session, "resource", "1.0", "request_response", "ComputerAXValueNumberSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_value_string_set", "ComputerAXValueStringSet", Session, "resource", "1.0", "request_response", "ComputerAXValueStringSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.ax_visible_text_range_set", "ComputerAXVisibleTextRangeSet", Session, "resource", "1.0", "request_response", "ComputerAXVisibleTextRangeSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.click", "ComputerClick", Session, "resource", "1.0", "request_response", "ComputerClickParams", "ComputerActionResult", TerminalEvidence, Ordinary, None),
    method!("computer.close_observation", "ComputerCloseObservation", Session, "resource", "1.0", "request_response", "FileReaderCloseParams", "FileReaderCloseResult", ActiveOnly, Control, Some((TransferAction::Close, Direction::ServerToClient))),
    method!("computer.close_screen_stream", "ComputerCloseScreenStream", Session, "resource", "1.0", "request_response", "ComputerCloseScreenStreamParams", "ComputerCloseScreenStreamResult", ActiveOnly, Control, Some((TransferAction::Close, Direction::ServerToClient))),
    method!("computer.describe", "ComputerDescribe", Session, "resource", "1.0", "request_response", "ComputerDescribeParams", "ComputerDescribeResult", ActiveOnly, Ordinary, None),
    method!("computer.drag", "ComputerDrag", Session, "resource", "1.0", "request_response", "ComputerDragParams", "ComputerActionResult", TerminalEvidence, Ordinary, None),
    method!("computer.move", "ComputerMove", Session, "resource", "1.0", "request_response", "ComputerMoveParams", "ComputerActionResult", TerminalEvidence, Ordinary, None),
    method!("computer.observe", "ComputerObserve", Session, "resource", "1.0", "request_response", "ComputerObserveParams", "ComputerObserveResult", ActiveOnly, Ordinary, Some((TransferAction::Open, Direction::ServerToClient))),
    method!("computer.open_screen_stream", "ComputerOpenScreenStream", Session, "resource", "1.0", "request_response", "ComputerOpenScreenStreamParams", "ComputerOpenScreenStreamResult", ActiveOnly, Ordinary, Some((TransferAction::Open, Direction::ServerToClient))),
    method!("computer.press_keys", "ComputerPressKeys", Session, "resource", "1.0", "request_response", "ComputerPressKeysParams", "ComputerActionResult", TerminalEvidence, Ordinary, None),
    method!("computer.read_clipboard", "ComputerReadClipboard", Session, "resource", "1.0", "request_response", "ComputerReadClipboardParams", "ComputerReadClipboardResult", ActiveOnly, Ordinary, None),
    method!("computer.scroll", "ComputerScroll", Session, "resource", "1.0", "request_response", "ComputerScrollParams", "ComputerActionResult", TerminalEvidence, Ordinary, None),
    method!("computer.type_text", "ComputerTypeText", Session, "resource", "1.0", "request_response", "ComputerTypeTextParams", "ComputerActionResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_collapse", "ComputerUIACollapse", Session, "resource", "1.0", "request_response", "ComputerUIACollapseParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_dock_set", "ComputerUIADockSet", Session, "resource", "1.0", "request_response", "ComputerUIADockSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_expand", "ComputerUIAExpand", Session, "resource", "1.0", "request_response", "ComputerUIAExpandParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_focus", "ComputerUIAFocus", Session, "resource", "1.0", "request_response", "ComputerUIAFocusParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_invoke", "ComputerUIAInvoke", Session, "resource", "1.0", "request_response", "ComputerUIAInvokeParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_legacy_default_action", "ComputerUIALegacyDefaultAction", Session, "resource", "1.0", "request_response", "ComputerUIALegacyDefaultActionParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_legacy_select", "ComputerUIALegacySelect", Session, "resource", "1.0", "request_response", "ComputerUIALegacySelectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_legacy_value_set", "ComputerUIALegacyValueSet", Session, "resource", "1.0", "request_response", "ComputerUIALegacyValueSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_range_add_selection", "ComputerUIARangeAddSelection", Session, "resource", "1.0", "request_response", "ComputerUIARangeAddSelectionParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_range_remove_selection", "ComputerUIARangeRemoveSelection", Session, "resource", "1.0", "request_response", "ComputerUIARangeRemoveSelectionParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_range_scroll_into_view", "ComputerUIARangeScrollIntoView", Session, "resource", "1.0", "request_response", "ComputerUIARangeScrollIntoViewParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_range_select", "ComputerUIARangeSelect", Session, "resource", "1.0", "request_response", "ComputerUIARangeSelectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_range_show_context_menu", "ComputerUIARangeShowContextMenu", Session, "resource", "1.0", "request_response", "ComputerUIARangeShowContextMenuParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_range_value_set", "ComputerUIARangeValueSet", Session, "resource", "1.0", "request_response", "ComputerUIARangeValueSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_realize", "ComputerUIARealize", Session, "resource", "1.0", "request_response", "ComputerUIARealizeParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_scroll_amount", "ComputerUIAScrollAmount", Session, "resource", "1.0", "request_response", "ComputerUIAScrollAmountParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_scroll_into_view", "ComputerUIAScrollIntoView", Session, "resource", "1.0", "request_response", "ComputerUIAScrollIntoViewParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_scroll_percent", "ComputerUIAScrollPercent", Session, "resource", "1.0", "request_response", "ComputerUIAScrollPercentParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_selection_add", "ComputerUIASelectionAdd", Session, "resource", "1.0", "request_response", "ComputerUIASelectionAddParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_selection_remove", "ComputerUIASelectionRemove", Session, "resource", "1.0", "request_response", "ComputerUIASelectionRemoveParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_selection_select", "ComputerUIASelectionSelect", Session, "resource", "1.0", "request_response", "ComputerUIASelectionSelectParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_show_context_menu", "ComputerUIAShowContextMenu", Session, "resource", "1.0", "request_response", "ComputerUIAShowContextMenuParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_toggle", "ComputerUIAToggle", Session, "resource", "1.0", "request_response", "ComputerUIAToggleParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_transform_move", "ComputerUIATransformMove", Session, "resource", "1.0", "request_response", "ComputerUIATransformMoveParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_transform_resize", "ComputerUIATransformResize", Session, "resource", "1.0", "request_response", "ComputerUIATransformResizeParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_transform_rotate", "ComputerUIATransformRotate", Session, "resource", "1.0", "request_response", "ComputerUIATransformRotateParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_transform_zoom", "ComputerUIATransformZoom", Session, "resource", "1.0", "request_response", "ComputerUIATransformZoomParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_transform_zoom_unit", "ComputerUIATransformZoomUnit", Session, "resource", "1.0", "request_response", "ComputerUIATransformZoomUnitParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_value_set", "ComputerUIAValueSet", Session, "resource", "1.0", "request_response", "ComputerUIAValueSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_view_set", "ComputerUIAViewSet", Session, "resource", "1.0", "request_response", "ComputerUIAViewSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_window_close", "ComputerUIAWindowClose", Session, "resource", "1.0", "request_response", "ComputerUIAWindowCloseParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.uia_window_state_set", "ComputerUIAWindowStateSet", Session, "resource", "1.0", "request_response", "ComputerUIAWindowStateSetParams", "AccessibilityMutationResult", TerminalEvidence, Ordinary, None),
    method!("computer.write_clipboard", "ComputerWriteClipboard", Session, "resource", "1.0", "request_response", "ComputerWriteClipboardParams", "ComputerWriteClipboardResult", TerminalEvidence, Ordinary, None),
    method!("computer.zoom", "ComputerZoom", Session, "resource", "1.0", "request_response", "ComputerZoomParams", "ComputerZoomResult", ActiveOnly, Ordinary, Some((TransferAction::Open, Direction::ServerToClient))),
    method!("device.describe", "DeviceDescribe", Device, "initialization", "1.0", "request_response", "DeviceDescribeParams", "DeviceDescribeResult", LedgerExternal, Ordinary, None),
    method!("device.metrics", "DeviceMetrics", Device, "resource", "1.0", "request_response", "DeviceMetricsParams", "DeviceMetricsResult", LedgerExternal, Ordinary, None),
    method!("directory.list", "DirectoryList", Device, "resource", "1.0", "request_response", "DirectoryListParams", "DirectoryListResult", LedgerExternal, Ordinary, None),
    method!("egress.update", "EgressUpdate", Session, "session", "1.0", "request_response", "EgressUpdateParams", "EgressUpdateResult", LedgerExternal, Ordinary, None),
    method!("environment.describe", "EnvironmentDescribe", Session, "common", "1.0", "request_response", "EnvironmentDescribeParams", "EnvironmentDescribeResult", ActiveOnly, Ordinary, None),
    method!("environment.readiness", "EnvironmentReadiness", Session, "common", "1.0", "request_response", "EnvironmentReadinessParams", "EnvironmentReadinessResult", ActiveOnly, Reconcile, None),
    method!("file.abort_writer", "FileAbortWriter", Session, "resource", "1.0", "request_response", "FileWriterAbortParams", "FileWriterAbortResult", ActiveOnly, Control, Some((TransferAction::Abort, Direction::ClientToServer))),
    method!("file.close_reader", "FileCloseReader", Session, "resource", "1.0", "request_response", "FileReaderCloseParams", "FileReaderCloseResult", ActiveOnly, Control, Some((TransferAction::Close, Direction::ServerToClient))),
    method!("file.commit_writer", "FileCommitWriter", Session, "resource", "1.0", "request_response", "FileWriterCommitParams", "FileWriterCommitResult", TerminalEvidence, Ordinary, Some((TransferAction::Commit, Direction::ClientToServer))),
    method!("file.copy", "FileCopy", Session, "resource", "1.0", "request_response", "FileCopyParams", "FileCopyResult", TerminalEvidence, Ordinary, None),
    method!("file.discover_documents", "FileDiscoverDocuments", Session, "resource", "1.0", "request_response", "FileDiscoverDocumentsParams", "FileDiscoverDocumentsResult", ActiveOnly, Ordinary, None),
    method!("file.find", "FileFind", Session, "resource", "1.0", "request_response", "FileFindParams", "FileFindResult", ActiveOnly, Ordinary, None),
    method!("file.list", "FileList", Session, "resource", "1.0", "request_response", "FileListParams", "FileListResult", ActiveOnly, Ordinary, None),
    method!("file.mkdir", "FileMkdir", Session, "resource", "1.0", "request_response", "FileMkdirParams", "FileMkdirResult", TerminalEvidence, Ordinary, None),
    method!("file.move", "FileMove", Session, "resource", "1.0", "request_response", "FileMoveParams", "FileMoveResult", TerminalEvidence, Ordinary, None),
    method!("file.open_reader", "FileOpenReader", Session, "resource", "1.0", "request_response", "FileReaderOpenParams", "FileReaderOpenResult", ActiveOnly, Ordinary, Some((TransferAction::Open, Direction::ServerToClient))),
    method!("file.open_writer", "FileOpenWriter", Session, "resource", "1.0", "request_response", "FileWriterOpenParams", "FileWriterOpenResult", ActiveOnly, Ordinary, Some((TransferAction::Open, Direction::ClientToServer))),
    method!("file.patch_text", "FilePatchText", Session, "resource", "1.0", "request_response", "FilePatchTextParams", "FilePatchTextResult", TerminalEvidence, Ordinary, None),
    method!("file.read_text", "FileReadText", Session, "resource", "1.0", "request_response", "FileReadTextParams", "FileReadTextResult", ActiveOnly, Ordinary, None),
    method!("file.remove", "FileRemove", Session, "resource", "1.0", "request_response", "FileRemoveParams", "FileRemoveResult", TerminalEvidence, Ordinary, None),
    method!("file.search", "FileSearch", Session, "resource", "1.0", "request_response", "FileSearchParams", "FileSearchResult", ActiveOnly, Ordinary, None),
    method!("file.stat", "FileStat", Session, "resource", "1.0", "request_response", "FileStatParams", "FileStatResult", ActiveOnly, Ordinary, None),
    method!("file.tree", "FileTree", Session, "resource", "1.0", "request_response", "FileTreeParams", "FileTreeResult", ActiveOnly, Ordinary, None),
    method!("file.write_text", "FileWriteText", Session, "resource", "1.0", "request_response", "FileWriteTextParams", "FileWriteTextResult", TerminalEvidence, Ordinary, None),
    method!("initialize", "Initialize", Device, "initialization", "1.0", "request_response", "InitializeParams", "InitializeResult", LedgerExternal, Ordinary, None),
    method!("operation.cancel", "OperationCancel", Session, "common", "1.0", "request_response", "OperationCancelParams", "OperationCancelResult", ActiveOnly, Control, None),
    method!("output.read", "OutputRead", Session, "output", "1.0", "request_response", "OutputReadParams", "OutputReadResult", ActiveOnly, Reconcile, None),
    method!("output.release", "OutputRelease", Session, "output", "1.0", "request_response", "OutputReleaseParams", "OutputReleaseResult", TerminalEvidence, Control, None),
    method!("port.inspect", "PortInspect", Session, "resource", "1.0", "request_response", "PortInspectParams", "PortInspectResult", ActiveOnly, Ordinary, None),
    method!("port.wait", "PortWait", Session, "resource", "1.0", "request_response", "PortWaitParams", "PortWaitResult", ActiveOnly, Ordinary, None),
    method!("process.close_stdin", "ProcessCloseStdin", Session, "process", "1.0", "request_response", "ProcessCloseStdinParams", "ProcessCloseStdinResult", TerminalEvidence, Ordinary, None),
    method!("process.inspect", "ProcessInspect", Session, "process", "1.0", "request_response", "ProcessInspectParams", "ProcessInspectResult", ActiveOnly, Reconcile, None),
    method!("process.kill", "ProcessKill", Session, "process", "1.0", "request_response", "ProcessKillParams", "ProcessKillResult", TerminalEvidence, Control, None),
    method!("process.release", "ProcessRelease", Session, "process", "1.0", "request_response", "ProcessReleaseParams", "ProcessReleaseResult", TerminalEvidence, Control, None),
    method!("process.resolve_start", "ProcessResolveStart", Session, "process", "1.0", "request_response", "ProcessResolveStartParams", "ProcessStartResult", ActiveOnly, Reconcile, None),
    method!("process.signal", "ProcessSignal", Session, "process", "1.0", "request_response", "ProcessSignalParams", "ProcessSignalResult", TerminalEvidence, Ordinary, None),
    method!("process.start", "ProcessStart", Session, "process", "1.0", "request_response", "ProcessStartParams", "ProcessStartResult", TerminalEvidence, Ordinary, None),
    method!("process.wait", "ProcessWait", Session, "process", "1.0", "request_response", "ProcessWaitParams", "ProcessWaitResult", ActiveOnly, Ordinary, None),
    method!("process.write_stdin", "ProcessWriteStdin", Session, "process", "1.0", "request_response", "ProcessWriteStdinParams", "ProcessWriteStdinResult", TerminalEvidence, Ordinary, None),
    method!("receipt.get", "ReceiptGet", Session, "common", "1.0", "request_response", "ReceiptGetParams", "ReceiptGetResult", ActiveOnly, Reconcile, None),
    method!("session.attach", "SessionAttach", Session, "session", "1.0", "request_response", "SessionAttachParams", "SessionOpenResult", LedgerExternal, Control, None),
    method!("session.close", "SessionClose", Session, "session", "1.0", "request_response", "SessionCloseParams", "SessionCloseResult", LedgerExternal, Control, None),
    method!("session.detach", "SessionDetach", Session, "session", "1.0", "request_response", "SessionDetachParams", "SessionDetachResult", LedgerExternal, Control, None),
    method!("session.keepalive", "SessionKeepalive", Session, "session", "1.0", "request_response", "SessionKeepaliveParams", "SessionKeepaliveResult", LedgerExternal, Keepalive, None),
    method!("session.open", "SessionOpen", Device, "session", "1.0", "request_response", "SessionOpenParams", "SessionOpenResult", LedgerExternal, Ordinary, None),
    method!("shell.exec", "ShellExec", Session, "command", "1.0", "request_response", "ShellExecParams", "ShellExecResult", TerminalEvidence, Ordinary, None),
 ];

#[must_use]
pub fn method(name: &str) -> Option<&'static MethodSpec> {
    METHODS
        .binary_search_by_key(&name, |spec| spec.name)
        .ok()
        .map(|i| &METHODS[i])
}

#[derive(Clone, Copy, Debug, thiserror::Error, Eq, PartialEq)]
pub enum CapabilityError {
    #[error("duplicate advertised EIP method")]
    Duplicate,
    #[error("unknown EIP method")]
    Unknown,
    #[error("unsupported EIP method")]
    Unsupported,
}

/// Effective known methods. Construction validates duplicates even for unknown names.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Capabilities(BTreeSet<&'static str>);

impl Capabilities {
    /// # Errors
    /// Rejects duplicate advertised names, including unknown names.
    pub fn advertised<'a>(
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, CapabilityError> {
        let mut seen = BTreeSet::new();
        for name in names {
            if !seen.insert(name) {
                return Err(CapabilityError::Duplicate);
            }
        }
        Ok(Self(
            seen.into_iter()
                .filter_map(method)
                .map(|spec| spec.name)
                .collect(),
        ))
    }

    #[must_use]
    pub fn all() -> Self {
        Self(METHODS.iter().map(|spec| spec.name).collect())
    }

    #[must_use]
    pub fn intersect(&self, other: &Self) -> Self {
        Self(self.0.intersection(&other.0).copied().collect())
    }

    #[must_use]
    pub fn is_subset(&self, other: &Self) -> bool {
        self.0.is_subset(&other.0)
    }

    /// # Errors
    /// Distinguishes unknown methods from known but unavailable ones.
    pub fn require(&self, name: &str) -> Result<&'static MethodSpec, CapabilityError> {
        let spec = method(name).ok_or(CapabilityError::Unknown)?;
        if !self.0.contains(name) {
            return Err(CapabilityError::Unsupported);
        }
        Ok(spec)
    }
}
