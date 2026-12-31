use super::{
    picker::{Picker, title},
    state::{AppState, Hit, Viewport},
    transcript::{clip, preview, wrap},
};
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Stylize},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Clear, Paragraph},
};
use serde_json::Value;
use unicode_width::UnicodeWidthStr;

fn clean(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}
fn n(size: usize) -> u16 {
    u16::try_from(size).unwrap_or(u16::MAX)
}
fn row(area: Rect, y: u16) -> Rect {
    Rect::new(area.x, y, area.width, 1)
}
fn middle(area: Rect, width: u16) -> Rect {
    let width = width.min(area.width);
    Rect::new(
        area.x + area.width.saturating_sub(width) / 2,
        area.y,
        width,
        area.height,
    )
}

#[expect(
    clippy::too_many_lines,
    reason = "render the composed terminal viewport and preserve public layout seams"
)]
pub fn render(frame: &mut Frame<'_>, app: &AppState) -> Viewport {
    let area = frame.area();
    let mut map = Viewport {
        width: area.width,
        ..Viewport::default()
    };
    if area.width < 16 || area.height < 7 {
        return map;
    }
    let side = if area.width >= 120 && !app.sidebar.hidden {
        30
    } else {
        0
    };
    if side > 0 {
        sidebar(frame, app, Rect::new(0, 0, side, area.height), &mut map);
    }
    let body = Rect::new(
        side + 2,
        0,
        area.width.saturating_sub(side + 4),
        area.height,
    );
    let width = usize::from(body.width);
    let interaction = app
        .view
        .interactions
        .first()
        .filter(|_| app.view.approvals.is_empty());
    let question = app.view.question();
    let editor = app
        .local
        .as_ref()
        .unwrap_or(if interaction.is_some() || question.is_some() {
            &app.view.interaction_response
        } else {
            &app.view.composer
        });
    let (lines, (cx, cy)) = editor.rows(width.saturating_sub(2));
    let h = n(lines.len()).min(6).min(area.height / 3);
    let offset = (n(cy) + 1).saturating_sub(h);
    let input_y = area.height.saturating_sub(2 + h);
    let divider = input_y.saturating_sub(1);
    frame.render_widget("─".repeat(width).dark_gray(), row(body, divider));
    let mut above = divider;
    if let Some(question) = question {
        above = question_card(frame, app, question, body, above);
    } else if !app.view.approvals.is_empty() {
        above = approval(frame, app, body, above, &mut map);
    } else if let Some(interaction) = interaction {
        above = above.saturating_sub(3);
        let message = interaction["message"].as_str().unwrap_or("");
        let server = interaction["server_id"].as_str().unwrap_or("MCP");
        let safe_line = |s: &str| {
            clip(
                &s.chars()
                    .map(|c| if c.is_control() { ' ' } else { c })
                    .collect::<String>(),
                width,
            )
        };
        frame.render_widget(
            Line::from(safe_line(&format!("{server} · {message}")).yellow()),
            row(body, above),
        );
        let prompt = &interaction["prompt"];
        let detail = if prompt["kind"] == "form" {
            let fields = prompt["schema"]["properties"]
                .as_object()
                .map_or_default(|keys| {
                    keys.iter()
                        .map(|(k, v)| format!("{k}: {}", v["type"].as_str().unwrap_or("value")))
                        .collect::<Vec<_>>()
                        .join(", ")
                });
            format!("Fields: {fields}")
        } else {
            format!(
                "Open {} · Ctrl+Y copies URL",
                prompt["host"].as_str().unwrap_or("verification URL")
            )
        };
        frame.render_widget(Line::from(safe_line(&detail)), row(body, above + 1));
        frame.render_widget(
            Line::from("Enter accept · Ctrl+D decline · Esc cancel".dark_gray()),
            row(body, above + 2),
        );
    }
    let history = Rect::new(body.x, 1, body.width, above.saturating_sub(2));
    transcript(frame, app, history, &mut map);
    for i in 0..h {
        let mut spans = vec![if i == 0 && app.local.is_some() {
            "L ".yellow().bold()
        } else if i == 0 {
            "› ".cyan().bold()
        } else {
            "│ ".dark_gray()
        }];
        if editor.text().is_empty() {
            if let Some(prediction) = app.ghost() {
                let text = prediction.text.lines().next().unwrap_or_default();
                spans.push(
                    format!(
                        "{}   Tab accept · Esc dismiss",
                        clip(&clean(text), width.saturating_sub(32))
                    )
                    .dark_gray(),
                );
            } else {
                spans.push(
                    if let Some(interaction) = interaction {
                        if interaction["prompt"]["kind"] == "form" {
                            "Enter response as a JSON object…"
                        } else {
                            "Return after completing verification…"
                        }
                    } else if question.is_some() {
                        if app.view.question_text {
                            "Type your answer, then Enter…"
                        } else {
                            "Navigate the Question Card above…"
                        }
                    } else if app.view.waiting() {
                        "Resolve approval above (y/n/d, Esc cancel)…"
                    } else if app.view.running() {
                        "Steer this run…"
                    } else {
                        "Ask anything…"
                    }
                    .dark_gray(),
                );
            }
        } else {
            spans.push(Span::raw(&lines[usize::from(i + offset)]));
        }
        frame.render_widget(Line::from(spans), row(body, input_y + i));
    }
    if question.is_some()
        || interaction.is_some_and(|i| i["prompt"]["kind"] == "form")
        || (interaction.is_none() && (!app.view.waiting() || !editor.text().is_empty()))
    {
        frame.set_cursor_position((
            body.x + 2 + n(cx).min(body.width.saturating_sub(3)),
            input_y + n(cy).saturating_sub(offset),
        ));
    }
    footer(frame, app, row(body, area.height.saturating_sub(1)));
    if let Some(panel) = &app.inspection {
        map.hits.clear();
        let width = body.width.min(100);
        let outer = Rect::new(middle(body, width).x, 0, width, divider + 1);
        let block = Block::bordered()
            .title(panel.title.clone())
            .title_bottom(" Esc close · ↑↓ scroll ");
        let inner = block.inner(outer);
        let lines = panel.text.lines().map(clean).collect::<Vec<_>>();
        let max = n(lines.len()).saturating_sub(inner.height);
        frame.render_widget(Clear, outer);
        frame.render_widget(block, outer);
        frame.render_widget(
            Paragraph::new(lines.join("\n")).scroll((panel.scroll.min(max), 0)),
            inner,
        );
    } else if let Some(review) = &app.mcp_review {
        map.hits.clear();
        let width = body.width.min(84);
        let panel = Rect::new(middle(body, width).x, 0, width, divider);
        let block = Block::bordered()
            .title(" Review Project MCP ")
            .title_bottom(" y Trust · Esc Cancel · ↑↓ Scroll ");
        let area = block.inner(panel);
        frame.render_widget(Clear, panel);
        frame.render_widget(block, panel);
        if area.width > 0 && area.height > 0 {
            let mut rows = Vec::new();
            for line in review.text.lines() {
                wrap(
                    &mut rows,
                    vec![Span::raw(line.to_owned())],
                    Span::raw(""),
                    usize::from(area.width),
                );
            }
            let lines = rows.into_iter().map(|row| row.line).collect::<Vec<_>>();
            let max_scroll = n(lines.len()).saturating_sub(area.height);
            frame.render_widget(
                Paragraph::new(lines).scroll((review.scroll.min(max_scroll), 0)),
                area,
            );
        }
    } else if let Some(picker) = &app.picker {
        overlay(frame, picker, body, divider, &mut map);
    } else if let Some(pane) = app.side.as_ref().filter(|pane| pane.visible) {
        side_pane(frame, body, pane);
    }
    map
}
fn side_pane(frame: &mut Frame<'_>, body: Rect, pane: &super::state::SidePane) {
    if body.height < 8 || body.width < 16 {
        return;
    }
    let width = body.width.min(84);
    let height = (body.height / 2).clamp(7, 18);
    let area = Rect::new(
        body.x + (body.width - width) / 2,
        body.bottom() - height - 2,
        width,
        height,
    );
    frame.render_widget(Clear, area);
    let hint = match pane.status.as_deref() {
        None => "Running… · Ctrl+C stop · Esc hide".to_owned(),
        Some("") => "Enter ask · /new [question] · Ctrl+Y copy · Esc hide".to_owned(),
        Some(status) => format!("{status} · /new · Esc hide"),
    };
    let clean = |text: &str| {
        text.chars()
            .filter(|ch| !ch.is_control() || *ch == '\n' || *ch == '\t')
            .collect::<String>()
    };
    let mut rows = Vec::new();
    let columns = usize::from(width.saturating_sub(2));
    for (question, answer) in pane
        .history
        .iter()
        .map(|(q, a)| (q.as_str(), a.as_str()))
        .chain(std::iter::once((
            pane.question.as_str(),
            pane.answer.as_str(),
        )))
    {
        if question.is_empty() {
            continue;
        }
        wrap(
            &mut rows,
            vec![clean(question).cyan()],
            Span::raw(""),
            columns,
        );
        for line in clean(answer).lines() {
            wrap(
                &mut rows,
                vec![Span::raw(line.to_owned())],
                Span::raw(""),
                columns,
            );
        }
        wrap(&mut rows, vec![Span::raw(" ")], Span::raw(""), columns);
    }
    let input_y = area.bottom().saturating_sub(2);
    let visible = usize::from(height.saturating_sub(3));
    let start = rows.len().saturating_sub(visible);
    let block = Block::default()
        .borders(Borders::ALL)
        .title(" Side chat ")
        .title_bottom(Line::from(hint).dark_gray());
    frame.render_widget(block, area);
    for (index, item) in rows.into_iter().skip(start).enumerate() {
        frame.render_widget(
            item.line,
            Rect::new(area.x + 1, area.y + 1 + n(index), width - 2, 1),
        );
    }
    let (lines, (cx, cy)) = pane.composer.rows(columns.saturating_sub(2));
    let text = lines.get(cy).map_or("", String::as_str);
    frame.render_widget(
        Line::from(vec!["> ".cyan(), Span::raw(clean(text))]),
        Rect::new(area.x + 1, input_y, width - 2, 1),
    );
    frame.set_cursor_position((area.x + 3 + n(cx).min(width.saturating_sub(5)), input_y));
}

fn sidebar(frame: &mut Frame<'_>, app: &AppState, area: Rect, map: &mut Viewport) {
    map.sidebar_width = area.width;
    let col = Rect::new(2, 0, area.width.saturating_sub(4), area.height);
    for y in 0..area.height {
        frame.render_widget(
            "│".dark_gray(),
            Rect::new(area.width.saturating_sub(1), y, 1, 1),
        );
    }
    frame.render_widget(
        Line::from(vec![
            "Threads".bold(),
            " ".repeat(usize::from(col.width).saturating_sub(13)).into(),
            "Ctrl+T".dark_gray(),
        ]),
        row(col, 1),
    );
    let mut lines = Vec::new();
    let mut selected = 0;
    for project in app
        .index
        .selectors
        .projects
        .iter()
        .map(|p| Some(&p.project_id))
        .chain(std::iter::once(None))
    {
        let name = project.map_or("Personal", String::as_str);
        let mut threads = app
            .index
            .threads
            .iter()
            .filter(|t| t.project_id.as_ref() == project)
            .peekable();
        if project.is_none() && threads.peek().is_none() && app.project.is_some() {
            continue;
        }
        let text = clip(name, usize::from(col.width).saturating_sub(2));
        let heading = if project == app.project.as_ref() {
            text.cyan().bold()
        } else {
            text.bold()
        };
        let key = project.cloned().unwrap_or_default();
        let closed = app.sidebar.collapsed.contains(&key);
        let arrow = if closed { "▸ " } else { "▾ " };
        lines.push((
            Line::from(vec![arrow.dark_gray(), heading]),
            Some(Hit::Project(key)),
        ));
        if closed {
            continue;
        }
        for t in threads {
            let current = app.id() == Some(&t.thread_id);
            if current {
                selected = lines.len();
            }
            let marker = match app.badge(&t.thread_id) {
                "!" => "!".yellow().bold(),
                "●" => "●".green(),
                _ => "·".dark_gray(),
            };
            let name = clip(
                &title(t).replace(['\n', '\r'], " "),
                usize::from(col.width).saturating_sub(5),
            );
            let cursor = if current { "› ".cyan() } else { "  ".into() };
            let text = if current {
                name.cyan().bold()
            } else {
                name.into()
            };
            lines.push((
                Line::from(vec![cursor, marker, "  ".into(), text]),
                Some(Hit::Thread(t.thread_id.clone())),
            ));
        }
        lines.push((Line::default(), None));
    }
    let height = usize::from(area.height.saturating_sub(5));
    map.sidebar_bottom = lines.len().saturating_sub(height);
    let start = app
        .sidebar
        .offset
        .unwrap_or_else(|| selected.saturating_sub(height.saturating_sub(1)))
        .min(map.sidebar_bottom);
    map.sidebar_top = start;
    for (i, (line, hit)) in lines.into_iter().skip(start).take(height).enumerate() {
        let line_area = row(col, 3 + n(i));
        if let Some(hit) = hit {
            map.hits.push((line_area, hit));
        }
        frame.render_widget(line, line_area);
    }
    frame.render_widget(
        "Ctrl+P  Projects".dark_gray(),
        row(col, area.height.saturating_sub(1)),
    );
}
fn transcript(frame: &mut Frame<'_>, app: &AppState, area: Rect, map: &mut Viewport) {
    if area.height == 0 {
        return;
    }
    let log = &app.view.log;
    let rows = log.rows(area.width.into());
    if rows.is_empty()
        && app.view.pending.is_none()
        && !app.view.running()
        && app.view.approvals.is_empty()
    {
        welcome(frame, app, area);
        return;
    }
    let extra = if app.view.pending.is_some() { 2 } else { 0 };
    let count = rows.len() + extra;
    let height = usize::from(area.height);
    map.height = height;
    map.bottom = count.saturating_sub(height);
    map.top = log.scroll.unwrap_or(map.bottom).min(map.bottom);
    for (i, item) in rows.into_iter().skip(map.top).take(height).enumerate() {
        let a = row(area, area.y + n(i));
        if let Some(id) = item.fold {
            map.hits.push((a, Hit::Fold(id)));
        }
        if let Some(code) = item.code {
            map.hits.push((a, Hit::Code(code)));
        }
        frame.render_widget(item.line, a);
    }
    if let Some(prompt) = &app.view.pending
        && count > map.top
        && count.saturating_sub(map.top) <= height
    {
        frame.render_widget(
            Line::from(vec!["│ ".blue(), prompt.replace('\n', " ").into()]),
            row(area, area.y + n(count.saturating_sub(map.top + 1))),
        );
    }
    if map.top < map.bottom {
        let bottom = area.bottom().saturating_sub(1);
        let label = if app.view.running() || log.unread {
            " ↓ New output "
        } else {
            " ↓ Latest "
        };
        let a = row(middle(area, n(label.width())), bottom);
        map.hits
            .retain(|(rect, _)| !rect.intersects(row(area, bottom)));
        frame.render_widget(Clear, row(area, bottom));
        frame.render_widget(label.cyan().bold(), a);
        map.hits.push((a, Hit::Follow));
    }
}
fn welcome(frame: &mut Frame<'_>, app: &AppState, area: Rect) {
    if area.height < 6 {
        return;
    }
    let y = area.y + (area.height / 2).saturating_sub(3);
    frame.render_widget(
        Line::from(vec!["Owl".cyan().bold(), "Agent".bold()]).centered(),
        row(area, y),
    );
    frame.render_widget(
        Line::from(if app.label() == "OwlAgent" {
            app.model().into()
        } else {
            format!("{}  ·  {}", app.label(), app.model())
        })
        .dark_gray()
        .centered(),
        row(area, y + 1),
    );
    let mut hints = vec![];
    for (key, name) in [
        ("/", "Commands"),
        ("@", "Files"),
        ("Ctrl+T", "Threads"),
        ("Ctrl+P", "Projects"),
    ] {
        if !hints.is_empty() {
            hints.push("    ".into());
        }
        hints.push(key.bold());
        hints.push(format!(" {name}").dark_gray());
    }
    frame.render_widget(Line::from(hints).centered(), row(area, y + 4));
}
fn question_card(
    frame: &mut Frame<'_>,
    app: &AppState,
    question: &Value,
    body: Rect,
    bottom: u16,
) -> u16 {
    let options = question["options"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    let rows = n(options.len().min(32))
        .min(6)
        .min(bottom.saturating_sub(4));
    let start = bottom.saturating_sub(2 + rows);
    let offset = app
        .view
        .question_cursor
        .saturating_sub(usize::from(rows.saturating_sub(1)));
    let prompt = clean(question["question"].as_str().unwrap_or_default());
    frame.render_widget(
        Line::from(
            format!(
                "Question · {}",
                clip(&prompt, usize::from(body.width.saturating_sub(12)))
            )
            .yellow()
            .bold(),
        ),
        row(body, start),
    );
    for (i, option) in options.iter().enumerate().skip(offset).take(rows.into()) {
        let cursor = if !app.view.question_text && i == app.view.question_cursor {
            "›"
        } else {
            " "
        };
        let checked = if app.view.question_choices.contains(&i) {
            "x"
        } else {
            " "
        };
        let label = clip(
            &clean(option.as_str().unwrap_or_default()),
            usize::from(body.width.saturating_sub(7)),
        );
        frame.render_widget(
            Line::from(format!("{cursor} [{checked}] {label}").cyan()),
            row(body, start + 1 + n(i - offset)),
        );
    }
    let min = question["min_selections"].as_u64().unwrap_or(0);
    let max = question["max_selections"].as_u64().unwrap_or(1);
    let text = if app.view.question_text {
        "Tab options"
    } else if question["allow_free_form"] == true {
        "↑↓ Space mark · Tab text"
    } else {
        "↑↓ Space mark"
    };
    frame.render_widget(
        Line::from(format!("{min}–{max} choices · {text} · Enter answer · Esc cancel").dark_gray()),
        row(body, bottom.saturating_sub(1)),
    );
    start
}

fn approval_details(app: &AppState, width: u16) -> Vec<super::transcript::Row> {
    let mut details = vec![];
    for request in &app.view.approvals {
        let native = request.pointer("/kind/external_result/arguments");
        let acp = request["kind"] == "acp_permission";
        if acp || native.is_some() {
            let options = native.map_or(&request["options"], |input| &input["options"]);
            if let Some(options) = options.as_array() {
                let text = options
                    .iter()
                    .enumerate()
                    .filter_map(|(i, v)| {
                        if acp {
                            v["name"].as_str().map(str::to_owned)
                        } else {
                            v.as_str().map(|s| format!("{} {s}", i + 1))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" · ");
                wrap(
                    &mut details,
                    vec![text.dark_gray()],
                    "   ".into(),
                    width.into(),
                );
            }
        } else if app.view.details {
            let name = request["target"].as_str().unwrap_or("tool");
            let proposal = &request["kind"]["approval"];
            let args = proposal.get("normalized").unwrap_or(&proposal["requested"]);
            wrap(
                &mut details,
                vec![format!("{name}  {args}").dark_gray()],
                "   ".into(),
                width.into(),
            );
        }
        if details.len() >= 6 {
            break;
        }
    }
    details
}
fn approval(
    frame: &mut Frame<'_>,
    app: &AppState,
    body: Rect,
    bottom: u16,
    map: &mut Viewport,
) -> u16 {
    let requests = &app.view.approvals;
    let details = approval_details(app, body.width);
    let h = n(details.len()).min(6).min(bottom.saturating_sub(2));
    let start = bottom.saturating_sub(2 + h);
    let first = &requests[0];
    let tool = first["target"].as_str().unwrap_or("tool");
    let title = if first["kind"] == "acp_permission" {
        first["title"].as_str().unwrap_or_default().to_owned()
    } else if let Some(question) = first
        .pointer("/kind/external_result/arguments/question")
        .and_then(Value::as_str)
    {
        question.to_owned()
    } else {
        preview(&first["kind"]["approval"]["requested"])
    };
    let more = if requests.len() > 1 {
        format!(" +{}", requests.len().saturating_sub(1))
    } else {
        String::new()
    };
    let summary = clip(
        &title,
        usize::from(body.width).saturating_sub(tool.width() + more.width() + 7),
    );
    frame.render_widget(
        Line::from(vec![
            "!  ".yellow().bold(),
            tool.bold(),
            more.yellow(),
            "   ".into(),
            summary.into(),
        ]),
        row(body, start),
    );
    for (i, line) in details.into_iter().take(h.into()).enumerate() {
        frame.render_widget(line.line, row(body, start + 1 + n(i)));
    }
    let mut x = body.x + 3;
    let controls: &[(&str, &str)] = if app.view.question().is_some() {
        &[("Esc", "Cancel")]
    } else {
        &[
            ("y", "Approve"),
            ("n", "Deny"),
            ("d", "Details"),
            ("Esc", "Cancel"),
        ]
    };
    for &(key, label) in controls {
        let rect = Rect::new(
            x,
            bottom.saturating_sub(1),
            n(label.len() + key.len() + 1),
            1,
        )
        .intersection(body);
        if rect.width == 0 {
            break;
        }
        frame.render_widget(
            Line::from(vec![key.yellow().bold(), format!(" {label}").into()]),
            rect,
        );
        map.hits.push((
            rect,
            Hit::Approval(if key == "Esc" {
                'x'
            } else {
                key.chars().next().unwrap()
            }),
        ));
        x += rect.width + 3;
    }
    start
}
fn footer(frame: &mut Frame<'_>, app: &AppState, area: Rect) {
    let waiting = app
        .index
        .runs
        .values()
        .filter(|r| r.status == "waiting_approval" && app.id() != Some(r.thread_id.as_str()))
        .count();
    let mut right = vec![];
    if app.reconnecting {
        right.push("reconnecting…".dark_gray());
    } else if let Some(toast) = &app.toast {
        right.push(clip(toast, usize::from(area.width) / 2).yellow());
    } else if let Some(status) = &app.view.result {
        right.push(status.as_str().yellow());
    } else if app.view.running() {
        right.push(["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"][app.tick % 10].cyan());
        right.push(" Running".cyan());
    }
    if waiting > 0 {
        right.push(format!("  ! {waiting}").yellow().bold());
    }
    if app.index.unread_inbox > 0 {
        right.push(format!("  Inbox {}", app.index.unread_inbox).dark_gray());
    }
    let right = Line::from(right);
    let room = usize::from(area.width).saturating_sub(right.width() + 1);
    let thread = app
        .current
        .as_ref()
        .map_or("New thread", title)
        .replace(['\n', '\r'], " ");
    let model = clip(app.model(), room);
    let mut available = room.saturating_sub(model.width());
    let mut detail = String::new();
    let mut add = |segment: &str| {
        if !segment.is_empty() && segment.width() + 3 <= available {
            detail.push_str(" · ");
            detail.push_str(segment);
            available = available.saturating_sub(segment.width() + 3);
        }
    };
    if app.remote && !app.reconnecting {
        add("remote");
    }
    if let Some(percent) = app.view.log.context {
        add(&format!("ctx {percent}%"));
    }
    add(app.env());
    match app.draft_mode {
        Some(owlagent_protocol::RunMode::Goal) => add("Goal mode"),
        Some(owlagent_protocol::RunMode::Worktree) => add("Worktree mode"),
        _ => (),
    }
    if let Some(goal) = app.current.as_ref().and_then(|thread| thread.goal.as_ref()) {
        add(&format!("Goal {:?}", goal.status));
    }
    if available >= 11 {
        detail.push_str(" · ");
        detail.push_str(&clip(&thread, available.saturating_sub(3)));
    }
    frame.render_widget(
        Line::from(vec![model.into(), detail.dark_gray()]),
        Rect {
            width: n(room),
            ..area
        },
    );
    frame.render_widget(right.right_aligned(), area);
}
fn overlay(frame: &mut Frame<'_>, p: &Picker, body: Rect, above: u16, map: &mut Viewport) {
    let width = body.width.min(64);
    let border = u16::from(above >= 6 && width >= 20);
    let margin = 1 + border;
    let header_height = if above >= 5 { 2 } else { 1 };
    let rows = n(p.matches.len())
        .clamp(1, 8)
        .min(above.saturating_sub(2 * border + header_height));
    let h = rows + header_height + 2 * border;
    let y = above.saturating_sub(h) / if p.inline { 1 } else { 2 };
    let x = if p.inline {
        body.x
    } else {
        middle(body, width).x
    };
    let panel = Rect::new(x, y, width, h);
    if p.inline {
        map.hits.retain(|(r, _)| !r.intersects(panel));
    } else {
        map.hits.clear();
        let buffer = frame.buffer_mut();
        for row in 0..above {
            for col in 0..map.width {
                let cell = &mut buffer[(col, row)];
                cell.set_fg(Color::DarkGray);
                cell.modifier.insert(Modifier::DIM);
            }
        }
    }
    let clear = if p.inline {
        panel
    } else {
        Rect::new(x.saturating_sub(1), y, width + 2, h).intersection(body)
    };
    frame.render_widget(Clear, clear);
    if border > 0 {
        frame.render_widget(
            Block::bordered()
                .border_type(BorderType::Rounded)
                .border_style(Color::DarkGray),
            panel,
        );
    }
    let width = width.saturating_sub(2 * margin);
    let y = y + border;
    let area = Rect::new(x + margin, y, width, h.saturating_sub(2 * border));
    let header = format!("{}  ", p.kind.title());
    let hint = if width >= 24 { "Esc" } else { "" };
    let room = usize::from(width).saturating_sub(hint.width() + 1);
    let query = if p.query.is_empty() {
        clip("Type to filter…", room.saturating_sub(header.width())).dark_gray()
    } else {
        clip(&p.query, room.saturating_sub(header.width())).into()
    };
    let cursor = n(header.width() + p.query.width()).min(n(room.saturating_sub(1)));
    frame.render_widget(
        Line::from(vec![clip(&header, room).cyan().bold(), query]),
        row(area, y),
    );
    frame.render_widget(Line::from(hint.dark_gray()).right_aligned(), row(area, y));
    if !p.inline {
        frame.set_cursor_position((area.x + cursor, y));
    }
    if p.matches.is_empty() && rows > 0 {
        frame.render_widget("  No matches".dark_gray(), row(area, y + header_height));
    }
    let start = (p.selected + 1).saturating_sub(usize::from(rows));
    for i in 0..rows {
        let index = start + usize::from(i);
        let Some(entry) = p.at(index) else {
            break;
        };
        let selected = index == p.selected;
        let detail = clip(&entry.detail, usize::from(width) / 2);
        let name = clip(
            &entry.label.replace(['\n', '\r'], " "),
            usize::from(width).saturating_sub(detail.width() + 5),
        );
        let gap = usize::from(width).saturating_sub(detail.width() + name.width() + 2);
        let prefix = if selected { "› ".cyan() } else { "  ".into() };
        let label = if selected {
            name.cyan().bold()
        } else {
            name.into()
        };
        let line = row(area, y + header_height + i);
        frame.render_widget(
            Line::from(vec![
                prefix,
                label,
                " ".repeat(gap).into(),
                detail.dark_gray(),
            ]),
            line,
        );
        map.hits.push((line, Hit::Pick(index)));
    }
}
