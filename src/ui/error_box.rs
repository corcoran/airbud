//! The box under the details panel with a failed task's error and traceback.

use ratatui::{Frame, layout::Rect, text::Line, widgets::Paragraph};

use crate::logic::details::wrap;
use crate::logic::task_error::{ErrorText, NO_ERROR_TAIL};
use crate::model::Model;
use crate::model::task_error::{ErrorTarget, TargetLabel};
use crate::ui::frame::{Keep, render_box};
use crate::ui::theme;

/// The fewest rows of panel area that split into a details box and an error
/// box with 3 rows inside each.
pub const SPLIT_MIN: u16 = 10;

/// The details box on top and the error box below, which takes half the area,
/// rounded down. `None` when the area is too short for both.
pub fn split(panel: Rect) -> Option<(Rect, Rect)> {
    if panel.height < SPLIT_MIN {
        return None;
    }
    let bottom = panel.height / 2;
    let top = Rect {
        height: panel.height - bottom,
        ..panel
    };
    let error = Rect {
        y: panel.y + top.height,
        height: bottom,
        ..panel
    };
    Some((top, error))
}

/// `Error · try 2`, with the instance or task when it isn't the cell's own task.
pub fn title(target: &ErrorTarget) -> String {
    let n = target.try_number;
    match (&target.label, target.has_error) {
        (TargetLabel::Instance(i), false) => format!("Instance {i}"),
        (TargetLabel::Instance(i), true) => format!("Error · instance {i} · try {n}"),
        (TargetLabel::Task(task), _) => format!("Error · {task} · try {n}"),
        (TargetLabel::Plain, _) => format!("Error · try {n}"),
    }
}

/// Draws the box. `focused` picks the border color. Its scroll is clamped to
/// the text and written back.
pub fn render(f: &mut Frame, area: Rect, model: &Model, target: &ErrorTarget, focused: bool) {
    if area.height == 0 || area.width == 0 {
        return;
    }
    let width = usize::from(area.width.saturating_sub(2));
    let lines = body(model, target, width);
    let room = usize::from(area.height.saturating_sub(2));
    model.ui.error_view.set(crate::model::ui::View {
        rows: room,
        max: lines.len().saturating_sub(room),
    });
    let top = model
        .ui
        .error_scroll
        .get()
        .min(lines.len().saturating_sub(room));
    model.ui.error_scroll.set(top);
    let more =
        (lines.len() > room && !focused).then(|| Line::styled("Tab to scroll", theme::SECONDARY));
    // The title says whose error it is, so the hint gives way first
    let inner = render_box(f, area, Line::raw(title(target)), more, focused, Keep::Left);
    let shown: Vec<Line> = lines.into_iter().skip(top).take(room).collect();
    f.render_widget(Paragraph::new(shown), inner);
}

/// The box's text, wrapped to `width` with a one-column margin.
fn body(model: &Model, target: &ErrorTarget, width: usize) -> Vec<Line<'static>> {
    let mut out = Vec::new();
    let mut push = |text: &str, style| {
        for piece in wrap(text, width.saturating_sub(1)) {
            out.push(Line::styled(format!(" {piece}"), style));
        }
    };
    if !target.has_error {
        push("This instance has no error.", theme::SECONDARY);
        return out;
    }
    match model.error_text(target) {
        None => push("loading…", theme::SECONDARY),
        Some(ErrorText::Found { summary, lines }) => {
            if let Some(summary) = summary {
                push(summary, theme::ERROR);
            }
            for line in lines {
                push(line, ratatui::style::Style::new());
            }
        }
        Some(ErrorText::NoError(lines)) => {
            push(
                &format!("No error found in the log. Its last {NO_ERROR_TAIL} lines:"),
                theme::SECONDARY,
            );
            for line in lines {
                push(line, ratatui::style::Style::new());
            }
        }
        Some(ErrorText::Unreadable(reason)) => {
            push(reason, theme::SECONDARY);
            push("L opens the log.", theme::SECONDARY);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::task_error::ErrorText;
    use crate::model::Model;
    use crate::model::task_error::testing::{
        feed, found, key, on_fan, on_plain, press, task_error_body,
    };
    use crate::model::task_error::{ErrorTarget, TargetLabel};
    use crate::services::instance::ResponseBody;
    use crate::ui::testing::{
        details_model, keys_box_rows, render_to_buffer, render_to_string, ti,
    };
    use crossterm::event::KeyCode;
    use ratatui::buffer::Buffer;
    use ratatui::style::Color;

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
    }

    fn line_of(out: &str, needle: &str) -> usize {
        out.lines()
            .position(|l| l.contains(needle))
            .unwrap_or_else(|| panic!("no {needle:?} in\n{out}"))
    }

    /// The foreground of the cell where `needle` starts.
    fn corner_fg(buffer: &Buffer, out: &str, needle: &str) -> Color {
        let y = line_of(out, needle);
        let line = out.lines().nth(y).unwrap();
        let x = line[..line.find(needle).unwrap()].chars().count();
        buffer[(x as u16, y as u16)].fg
    }

    #[test]
    fn a_failed_cell_splits_the_panel_with_the_error_box() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(
            &mut m,
            task_error_body("plain", 1, found("ValueError: boom")),
        );
        let out = draw(&m, 119, 40);
        let details = line_of(&out, "┌ Run ");
        let error = line_of(&out, "┌ Error · try 1");
        assert!(details < error, "{out}");
        assert!(out.contains("ValueError: boom"), "{out}");
        assert_eq!(draw(&m, 170, 40).matches("┌ Error · try 1").count(), 1);
    }

    #[test]
    fn the_box_says_loading_until_the_log_arrives() {
        let mut m = details_model();
        on_plain(&mut m);
        let out = draw(&m, 119, 40);
        assert!(out.contains("loading…"), "{out}");
    }

    #[test]
    fn the_box_says_why_the_log_could_not_be_read() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Unreadable("CloudWatch has no log for this task.".into()),
            ),
        );
        let out = draw(&m, 119, 40);
        assert!(
            out.contains("CloudWatch has no log for this task.")
                && out.contains("L opens the log."),
            "{out}"
        );
    }

    #[test]
    fn the_box_shows_the_last_lines_when_no_error_was_found() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::NoError(vec!["10:00:00 INFO done".into()]),
            ),
        );
        let out = draw(&m, 119, 40);
        assert!(
            out.contains("No error found in the log. Its last 20 lines:")
                && out.contains("10:00:00 INFO done"),
            "{out}"
        );
    }

    #[test]
    fn the_list_cursor_on_an_instance_with_no_error_shows_the_no_error_line() {
        let mut m = details_model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Up);
        let out = draw(&m, 119, 40);
        assert!(
            out.contains("┌ Instance 0") && out.contains("This instance has no error."),
            "{out}"
        );
    }

    #[test]
    fn a_success_cell_has_no_error_box() {
        let mut m = details_model();
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "success")],
            },
        );
        on_plain(&mut m);
        let out = draw(&m, 119, 40);
        assert!(!out.contains("┌ Error"), "{out}");
    }

    #[test]
    fn a_short_panel_gets_an_error_row_and_tab_still_opens_the_box() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(
            &mut m,
            task_error_body("plain", 1, found("ValueError: boom")),
        );
        let out = draw(&m, 100, 24);
        assert!(
            !out.contains("┌ Error") && out.contains("ValueError: boom"),
            "{out}"
        );
        assert!(
            out.lines()
                .any(|l| l.contains(" Error ") && l.contains("ValueError: boom")),
            "{out}"
        );
        press(&mut m, KeyCode::BackTab);
        let out = draw(&m, 100, 24);
        assert!(out.contains("┌ Error · try 1"), "{out}");
    }

    #[test]
    fn the_short_panel_error_row_holds_its_place_while_the_log_loads() {
        let mut m = details_model();
        on_plain(&mut m);
        let row = |out: &str| {
            out.lines()
                .position(|l| l.contains(" Error ") && !l.contains("┌"))
                .unwrap_or_else(|| panic!("no Error row:\n{out}"))
        };
        let loading = draw(&m, 100, 24);
        assert!(
            loading
                .lines()
                .nth(row(&loading))
                .unwrap()
                .contains("loading…"),
            "{loading}"
        );
        feed(
            &mut m,
            task_error_body("plain", 1, found("ValueError: boom")),
        );
        let found = draw(&m, 100, 24);
        assert_eq!(row(&found), row(&loading), "the rows below do not move");
    }

    #[test]
    fn the_short_panel_error_row_names_the_key_that_reaches_the_error() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: None,
                    lines: vec!["ERROR boom".into()],
                },
            ),
        );
        let out = draw(&m, 100, 24);
        assert!(out.contains("Shift-Tab shows the error."), "{out}");
    }

    #[test]
    fn with_no_room_for_a_panel_the_focused_box_takes_the_grids_place() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(
            &mut m,
            task_error_body("plain", 1, found("ValueError: boom")),
        );
        let out = draw(&m, 100, 20);
        assert!(!out.contains("ValueError: boom"), "{out}");
        press(&mut m, KeyCode::BackTab);
        let out = draw(&m, 100, 20);
        assert!(
            out.contains("┌ Error · try 1") && !out.contains("┌ DAGs"),
            "{out}"
        );
    }

    #[test]
    fn the_focused_box_has_a_cyan_border() {
        let mut m = details_model();
        on_plain(&mut m);
        press(&mut m, KeyCode::BackTab);
        let out = draw(&m, 119, 40);
        let buffer = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        assert_eq!(corner_fg(&buffer, &out, "┌ Error · try 1"), Color::Cyan);
        assert_eq!(
            corner_fg(&buffer, &out, "┌ DAGs"),
            crate::ui::theme::GRAY,
            "the grid gives up the focus"
        );
        assert_eq!(corner_fg(&buffer, &out, "┌ Run "), crate::ui::theme::GRAY);
    }

    #[test]
    fn an_overflowing_unfocused_box_says_tab_to_scroll() {
        let mut m = details_model();
        on_plain(&mut m);
        let lines = (0..60).map(|i| format!("line {i}")).collect();
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: Some("E: x".into()),
                    lines,
                },
            ),
        );
        let error_title = |out: &str| {
            out.lines()
                .nth(line_of(out, "┌ Error"))
                .unwrap()
                .to_string()
        };
        assert!(error_title(&draw(&m, 119, 40)).contains("Tab to scroll"));
        press(&mut m, KeyCode::BackTab);
        assert!(!error_title(&draw(&m, 119, 40)).contains("Tab to scroll"));
    }

    #[test]
    fn scrolling_the_focused_box_moves_its_text() {
        let mut m = details_model();
        on_plain(&mut m);
        let lines = (0..60).map(|i| format!("line {i}")).collect();
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: Some("E: x".into()),
                    lines,
                },
            ),
        );
        press(&mut m, KeyCode::BackTab);
        press(&mut m, KeyCode::End);
        let out = draw(&m, 119, 40);
        assert!(out.contains("line 59") && !out.contains("E: x"), "{out}");
    }

    #[test]
    fn titles_name_the_instance_and_the_task() {
        let t = |label, has_error| ErrorTarget {
            key: key("fan"),
            try_number: 1,
            label,
            has_error,
        };
        assert_eq!(title(&t(TargetLabel::Plain, true)), "Error · try 1");
        assert_eq!(
            title(&t(TargetLabel::Instance(1), true)),
            "Error · instance 1 · try 1"
        );
        assert_eq!(
            title(&t(TargetLabel::Task("fan[1]".into()), true)),
            "Error · fan[1] · try 1"
        );
        assert_eq!(title(&t(TargetLabel::Instance(7), false)), "Instance 7");
    }

    #[test]
    fn the_keys_box_shows_the_box_keys_while_it_has_focus() {
        let mut m = details_model();
        on_plain(&mut m);
        press(&mut m, KeyCode::BackTab);
        let rows = keys_box_rows(&draw(&m, 119, 40));
        assert!(
            rows.iter()
                .any(|r| r.contains("↑↓ scroll  PgUp/PgDn page  L log  Tab/Esc back")),
            "{rows:?}"
        );
        m.ui.vim_mode = true;
        let rows = keys_box_rows(&draw(&m, 119, 40));
        assert!(
            rows.iter()
                .any(|r| r.contains("↑↓/jk scroll  PgUp/PgDn page  L log  Tab/Esc back")),
            "{rows:?}"
        );
    }

    #[test]
    fn the_list_marks_the_errors_instance_in_gray_while_the_box_has_focus() {
        use ratatui::style::Modifier;
        let mut m = details_model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Tab);
        let out = draw(&m, 119, 40);
        let buffer = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        let y = line_of(&out, " 1  failed");
        let line = out.lines().nth(y).unwrap();
        let x = line[..line.find(" 1  failed").unwrap()].chars().count() as u16 + 1;
        let cell = &buffer[(x, y as u16)];
        assert!(cell.modifier.contains(Modifier::REVERSED), "{out}");
        assert_eq!(cell.fg, crate::ui::theme::GRAY);
    }

    #[test]
    fn only_boxes_without_the_focus_show_the_scroll_hint() {
        let mut m = details_model();
        on_fan(&mut m);
        let title =
            |out: &str, needle: &str| out.lines().nth(line_of(out, needle)).unwrap().to_string();
        press(&mut m, KeyCode::Tab);
        let out = draw(&m, 119, 40);
        assert!(!title(&out, "┌ Run ").contains("Tab to scroll"), "{out}");
        press(&mut m, KeyCode::Tab);
        let out = draw(&m, 119, 40);
        assert!(title(&out, "┌ Run ").contains("Tab to scroll"), "{out}");
        assert!(!title(&out, "┌ Error").contains("Tab to scroll"), "{out}");
    }

    /// The cursor stays on the DAG row, whose details overflow a short panel.
    fn dag_row_details_focused(m: &mut Model) {
        press(m, KeyCode::Tab);
    }

    #[test]
    fn a_burst_of_downs_stops_at_the_end_and_up_moves_at_once() {
        let mut m = details_model();
        dag_row_details_focused(&mut m);
        draw(&m, 100, 24);
        let max = m.ui.panel_view.get().max;
        assert!(max > 0, "the DAG's details overflow a short panel");
        for _ in 0..(max + 20) {
            press(&mut m, KeyCode::Down);
        }
        assert_eq!(m.ui.panel_scroll.get(), max);
        press(&mut m, KeyCode::Up);
        assert_eq!(m.ui.panel_scroll.get(), max - 1);
    }

    #[test]
    fn a_page_is_the_boxs_height_less_one() {
        let mut m = details_model();
        dag_row_details_focused(&mut m);
        // A panel whose page differs from the fixed 5 rows used before a frame
        draw(&m, 100, 26);
        let view = m.ui.panel_view.get();
        assert!(view.rows > 1 && view.rows - 1 != 5, "{view:?}");
        press(&mut m, KeyCode::PageDown);
        assert_eq!(m.ui.panel_scroll.get(), (view.rows - 1).min(view.max));
    }

    #[test]
    fn home_and_end_reach_the_ends_of_the_details() {
        let mut m = details_model();
        dag_row_details_focused(&mut m);
        draw(&m, 100, 24);
        press(&mut m, KeyCode::End);
        let out = draw(&m, 100, 24);
        assert!(out.contains("DAG docs"), "{out}");
        press(&mut m, KeyCode::Home);
        let out = draw(&m, 100, 24);
        assert!(out.contains("Runs shown"), "{out}");
    }

    #[test]
    fn the_error_box_stops_at_its_end_too() {
        let mut m = details_model();
        on_plain(&mut m);
        let lines = (0..60).map(|i| format!("line {i}")).collect();
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: Some("E: x".into()),
                    lines,
                },
            ),
        );
        press(&mut m, KeyCode::BackTab);
        draw(&m, 119, 40);
        let max = m.ui.error_view.get().max;
        assert!(max > 0);
        for _ in 0..(max + 20) {
            press(&mut m, KeyCode::Down);
        }
        press(&mut m, KeyCode::Up);
        assert_eq!(m.ui.error_scroll.get(), max - 1);
    }

    #[test]
    fn keys_before_the_first_frame_still_scroll() {
        let mut m = details_model();
        dag_row_details_focused(&mut m);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.panel_scroll.get(), 1);
    }

    #[test]
    fn a_shorter_text_clamps_the_scroll() {
        let mut m = details_model();
        on_plain(&mut m);
        let long = (0..60).map(|i| format!("line {i}")).collect();
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: None,
                    lines: long,
                },
            ),
        );
        press(&mut m, KeyCode::BackTab);
        draw(&m, 119, 40);
        press(&mut m, KeyCode::End);
        // A second answer for the same try replaces the text
        feed(&mut m, task_error_body("plain", 1, found("short")));
        draw(&m, 119, 40);
        assert_eq!(m.ui.error_scroll.get(), 0);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.error_scroll.get(), 0, "nothing to scroll");
    }

    #[test]
    fn page_keys_on_the_grid_scroll_the_details_by_their_height() {
        let mut m = details_model();
        draw(&m, 100, 24);
        let view = m.ui.panel_view.get();
        press(&mut m, KeyCode::PageDown);
        assert_eq!(m.ui.panel_scroll.get(), (view.rows - 1).min(view.max));
        for _ in 0..20 {
            press(&mut m, KeyCode::PageDown);
        }
        assert_eq!(m.ui.panel_scroll.get(), view.max);
    }

    #[test]
    fn the_focused_details_box_has_the_cyan_border() {
        let mut m = details_model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        let out = draw(&m, 119, 40);
        let buffer = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        assert_eq!(corner_fg(&buffer, &out, "┌ Run "), Color::Cyan);
        assert_eq!(corner_fg(&buffer, &out, "┌ DAGs"), crate::ui::theme::GRAY);
        assert_eq!(corner_fg(&buffer, &out, "┌ Error"), crate::ui::theme::GRAY);
    }

    #[test]
    fn a_vanished_error_box_draws_the_focus_on_the_details() {
        let mut m = details_model();
        on_plain(&mut m);
        press(&mut m, KeyCode::BackTab);
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "success")],
            },
        );
        let out = draw(&m, 119, 40);
        let buffer = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        assert_eq!(corner_fg(&buffer, &out, "┌ Run "), Color::Cyan);
        assert_eq!(corner_fg(&buffer, &out, "┌ DAGs"), crate::ui::theme::GRAY);
    }

    #[test]
    fn an_overflowing_unfocused_details_box_says_tab_to_scroll() {
        let mut m = details_model();
        let out = draw(&m, 100, 24);
        let title = out
            .lines()
            .nth(line_of(&out, "┌ DAG d"))
            .unwrap()
            .to_string();
        assert!(
            title.contains("Tab to scroll") && !out.contains("PgUp/PgDn scroll"),
            "{out}"
        );
        press(&mut m, KeyCode::Tab);
        let out = draw(&m, 100, 24);
        assert!(!out.contains("Tab to scroll"), "{out}");
    }

    #[test]
    fn the_keys_box_shows_the_details_keys_while_they_have_focus() {
        let mut m = details_model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        let rows = keys_box_rows(&draw(&m, 119, 40));
        assert!(
            rows.iter()
                .any(|r| r.contains("↑↓ scroll  PgUp/PgDn page  D docs  Tab error  Esc back")),
            "{rows:?}"
        );
        let mut m = details_model();
        press(&mut m, KeyCode::Tab);
        m.ui.vim_mode = true;
        let rows = keys_box_rows(&draw(&m, 119, 40));
        assert!(
            rows.iter()
                .any(|r| r.contains("↑↓/jk scroll  PgUp/PgDn page  D docs  Tab/Esc back")),
            "{rows:?}"
        );
    }

    #[test]
    fn with_no_room_for_a_panel_the_focused_details_take_the_grids_place() {
        let mut m = details_model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        let out = draw(&m, 100, 20);
        assert!(out.contains("┌ Run ") && !out.contains("┌ DAGs"), "{out}");
    }

    #[test]
    fn a_grid_move_forgets_the_last_cells_size_before_the_next_frame() {
        let mut m = details_model();
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "success")],
            },
        );
        on_plain(&mut m);
        draw(&m, 119, 48);
        assert_eq!(m.ui.panel_view.get().max, 0, "the task's details fit");
        // Up to the DAG row and page down before a frame draws it
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::PageDown);
        assert!(m.ui.panel_scroll.get() > 0, "the page key is not lost");
    }

    #[test]
    fn a_box_hidden_on_the_last_frame_scrolls_to_its_real_end() {
        let mut m = details_model();
        on_plain(&mut m);
        let lines = (0..60).map(|i| format!("line {i}")).collect();
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: None,
                    lines,
                },
            ),
        );
        draw(&m, 119, 40);
        // A short panel has no error box until it has the focus
        draw(&m, 100, 24);
        press(&mut m, KeyCode::BackTab);
        press(&mut m, KeyCode::End);
        let out = draw(&m, 100, 24);
        assert!(out.contains("line 59"), "{out}");
    }

    #[test]
    fn a_narrow_overflowing_box_keeps_its_title_over_the_hint() {
        let mut m = details_model();
        on_plain(&mut m);
        let lines = (0..60).map(|i| format!("line {i}")).collect();
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: None,
                    lines,
                },
            ),
        );
        let target = ErrorTarget {
            key: key("plain"),
            try_number: 1,
            label: TargetLabel::Task("load_customer_orders".into()),
            has_error: true,
        };
        let out = render_to_string(40, 10, |f| render(f, f.area(), &m, &target, false));
        let top = out.lines().next().unwrap();
        assert!(
            top.contains("Error · load_customer_orders · try 1"),
            "{top}"
        );
    }

    fn ctrl(m: &mut Model, c: char) {
        crate::handlers::keyboard::handle_key(
            m,
            crossterm::event::KeyEvent::new(
                KeyCode::Char(c),
                crossterm::event::KeyModifiers::CONTROL,
            ),
        );
    }

    #[test]
    fn half_pages_scroll_the_focused_details() {
        let mut m = details_model();
        dag_row_details_focused(&mut m);
        draw(&m, 100, 26);
        let half = (m.ui.panel_view.get().rows - 1).div_ceil(2);
        ctrl(&mut m, 'd');
        assert_eq!(m.ui.panel_scroll.get(), half);
        ctrl(&mut m, 'u');
        assert_eq!(m.ui.panel_scroll.get(), 0);
    }

    #[test]
    fn half_pages_scroll_the_focused_error_box() {
        let mut m = details_model();
        on_plain(&mut m);
        let lines = (0..60).map(|i| format!("line {i}")).collect();
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: None,
                    lines,
                },
            ),
        );
        press(&mut m, KeyCode::BackTab);
        draw(&m, 119, 40);
        let half = (m.ui.error_view.get().rows - 1).div_ceil(2);
        ctrl(&mut m, 'd');
        assert_eq!(m.ui.error_scroll.get(), half);
        ctrl(&mut m, 'u');
        assert_eq!(m.ui.error_scroll.get(), 0);
    }

    #[test]
    fn j_and_k_scroll_the_focused_details_only_in_vim_mode() {
        let mut m = details_model();
        dag_row_details_focused(&mut m);
        draw(&m, 100, 24);
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(m.ui.panel_scroll.get(), 0);
        m.ui.vim_mode = true;
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(m.ui.panel_scroll.get(), 1);
        press(&mut m, KeyCode::Char('k'));
        assert_eq!(m.ui.panel_scroll.get(), 0);
    }

    #[test]
    fn a_split_box_at_60_columns_wraps_and_stops_at_its_end() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(
            &mut m,
            task_error_body(
                "plain",
                1,
                ErrorText::Found {
                    summary: None,
                    lines: vec!["x".repeat(200), "end".into()],
                },
            ),
        );
        let out = draw(&m, 60, 40);
        assert!(
            out.contains("┌ Run ") && out.contains("┌ Error"),
            "split: {out}"
        );
        assert!(out.lines().all(|l| l.chars().count() <= 60), "{out}");
        press(&mut m, KeyCode::BackTab);
        draw(&m, 60, 40);
        press(&mut m, KeyCode::End);
        assert_eq!(m.ui.error_scroll.get(), m.ui.error_view.get().max);
        assert!(draw(&m, 60, 40).contains(" end"));
    }

    #[test]
    fn a_narrow_box_wraps_without_panicking() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(&mut m, task_error_body("plain", 1, found(&"x".repeat(200))));
        press(&mut m, KeyCode::BackTab);
        for _ in 0..50 {
            press(&mut m, KeyCode::Down);
        }
        let out = draw(&m, 60, 24);
        assert!(out.contains("┌ Error"), "{out}");
    }
}
