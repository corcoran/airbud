//! The add, edit and delete dialogs for variables.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Clear, Paragraph, Wrap},
};

use crate::logic::review::ReviewLine;
use crate::logic::secrets::should_hide;
use crate::logic::text_box::TextBox;
use crate::logic::variable_edit::review;
use crate::model::ui::{EditStage, VariableDelete, VariableDialog, VariableField};
use crate::ui::dialogs::{around, centered, frame, scrolled};
use crate::ui::frame::fit_spans;
use crate::ui::theme;

const FORM_HINT: &str = " ⇥ next field  ^E editor  ^S review  Esc cancel ";
const HIDDEN: &str = "••••••••  hidden · ^R shows";
const LABEL_WIDTH: usize = 11;
/// Value lines the form shows at once.
const VALUE_ROWS: usize = 6;
const DELETE_VALUE_ROWS: usize = 5;

fn shown_name(production: bool, name: &str) -> String {
    if production {
        name.to_uppercase()
    } else {
        name.to_string()
    }
}

/// The edit dialog's bottom hint for its stage. The keys box shows it too, trimmed.
pub fn variable_hint(d: &VariableDialog) -> &'static str {
    if d.loading {
        return " Esc cancel ";
    }
    match d.stage {
        EditStage::Editing => FORM_HINT,
        EditStage::Review if d.production => " y save  any other key goes back ",
        EditStage::Review => " y or ⏎ save  Esc back ",
        EditStage::Sending => " Esc hides this ",
    }
}

/// The delete dialog's bottom hint. The keys box shows it too, trimmed.
pub fn delete_hint(d: &VariableDelete) -> &'static str {
    if d.sending {
        " Esc hides this "
    } else if d.production {
        " y delete  any other key cancels "
    } else {
        " y or ⏎ delete  Esc cancel "
    }
}

fn boxed(title: &str, hint: &'static str, production: bool) -> ratatui::widgets::Block<'static> {
    let mut block = frame(title, hint);
    if production {
        block = block
            .border_style(theme::PRODUCTION)
            .title_style(theme::PRODUCTION);
    }
    block
}

/// A line of `text` clipped to `room` chars, scrolled sideways so `cursor`
/// (a char column) stays in view. The cursor cell is drawn reversed.
fn text_line(text: &str, cursor: Option<usize>, room: usize) -> Vec<Span<'static>> {
    let room = room.max(2);
    let len = text.chars().count();
    let start = cursor.map_or(0, |c| (c + 1).saturating_sub(room));
    let visible: String = text.chars().skip(start).take(room).collect();
    let Some(c) = cursor else {
        return vec![Span::raw(visible)];
    };
    let at = c - start;
    let before: String = visible.chars().take(at).collect();
    let under = visible.chars().nth(at);
    let after: String = visible.chars().skip(at + 1).collect();
    debug_assert!(c <= len);
    vec![
        Span::raw(before),
        Span::styled(
            under.map_or(" ".to_string(), String::from),
            Style::new().add_modifier(Modifier::REVERSED),
        ),
        Span::raw(after),
    ]
}

fn field_rows(
    label: &str,
    focused: bool,
    b: &TextBox,
    masked: bool,
    max_rows: usize,
    room: usize,
) -> Vec<Line<'static>> {
    let mark = if focused { "▸" } else { " " };
    let head = |label: &str| format!(" {mark} {label:<LABEL_WIDTH$}  ");
    let indent = " ".repeat(LABEL_WIDTH + 6);
    if masked {
        return vec![Line::from(vec![
            Span::raw(head(label)),
            Span::styled(HIDDEN, theme::SECONDARY),
        ])];
    }
    let (row, col) = b.cursor();
    let lines = b.lines();
    let first = (row + 1)
        .saturating_sub(max_rows)
        .min(lines.len().saturating_sub(max_rows));
    let end = (first + max_rows).min(lines.len());
    (first..end)
        .map(|i| {
            let mut spans = vec![Span::raw(if i == first {
                head(label)
            } else {
                indent.clone()
            })];
            let cursor = (focused && i == row).then_some(col);
            spans.extend(text_line(&lines[i], cursor, room));
            Line::from(spans)
        })
        .collect()
}

fn review_lines(d: &VariableDialog) -> Vec<Line<'static>> {
    review(
        d.opened.as_ref(),
        &d.key.text(),
        &d.value.text(),
        &d.description.text(),
        d.hidden(),
    )
    .into_iter()
    .map(|l| match l {
        ReviewLine::Key(k) => {
            Line::styled(format!(" {k}"), Style::new().add_modifier(Modifier::BOLD))
        }
        ReviewLine::Label(s) => Line::styled(format!(" {s}"), theme::SECONDARY),
        ReviewLine::Old(s) => Line::styled(format!("   - {s}"), theme::ERROR),
        ReviewLine::New(s) => Line::styled(format!("   + {s}"), theme::OK),
        ReviewLine::Change { label, new, .. } => Line::from(format!(" {label}  {new}")),
        ReviewLine::Note(s) => Line::styled(format!(" {s}"), theme::SECONDARY),
    })
    .collect()
}

pub fn render_variable_edit(f: &mut Frame, area: Rect, d: &VariableDialog) {
    let name = shown_name(d.production, &d.instance_name);
    let adding = d.opened.is_none();
    let title = match (d.stage, adding) {
        (EditStage::Editing, false) => format!("Edit variable on {name}"),
        (EditStage::Editing, true) => format!("Add variable on {name}"),
        (_, false) => format!("Save variable on {name}"),
        (_, true) => format!("Add variable on {name}"),
    };
    let width = area.width.saturating_sub(4).clamp(1, 96).min(area.width);
    let inner = usize::from(width.saturating_sub(2)).max(1);
    let rows_of = |l: &Line| l.width().max(1).div_ceil(inner);
    // `centered` keeps a dialog two rows short of the screen; two more are its borders
    let room = usize::from(area.height.saturating_sub(4)).max(1);

    let mut pinned: Vec<Line<'static>> = Vec::new();
    if let Some(error) = &d.error
        && !d.loading
    {
        pinned.push(Line::default());
        pinned.push(Line::styled(format!(" {error}"), theme::ERROR));
    }
    let mut focus = None;
    let mut review_body = false;
    let body: Vec<Line<'static>> = if d.loading {
        vec![Line::styled(" Asking Airflow…", theme::SECONDARY)]
    } else if d.stage == EditStage::Sending {
        vec![Line::from(" Sending…")]
    } else if d.stage == EditStage::Review {
        review_body = true;
        review_lines(d)
    } else {
        if d.editor_warned {
            pinned.insert(0, Line::default());
            pinned.insert(
                1,
                Line::styled(" Your editor may keep its own copy.", theme::WARNING),
            );
        }
        let text_room = inner.saturating_sub(LABEL_WIDTH + 7);
        let on = |field| d.focus == field;
        let mut lines = field_rows("key", on(VariableField::Key), &d.key, false, 1, text_room);
        let value_at = lines.len();
        let value_rows = VALUE_ROWS.min(room.saturating_sub(4).max(1));
        lines.extend(field_rows(
            "value",
            on(VariableField::Value),
            &d.value,
            d.hidden(),
            value_rows,
            text_room,
        ));
        if on(VariableField::Value) {
            focus = Some(value_at);
        }
        lines.extend(field_rows(
            "description",
            on(VariableField::Description),
            &d.description,
            false,
            1,
            text_room,
        ));
        lines
    };
    let budget = room.saturating_sub(pinned.iter().map(rows_of).sum());
    let mut lines = if review_body {
        scrolled(body, d.scroll, budget, rows_of)
    } else {
        around(body, focus, budget, rows_of)
    };
    lines.extend(pinned);
    let rows: usize = lines.iter().map(rows_of).sum();
    let rect = centered(area, width, rows.min(room) + 2);
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(boxed(&title, variable_hint(d), d.production)),
        rect,
    );
}

pub fn render_variable_delete(f: &mut Frame, area: Rect, d: &VariableDelete) {
    let name = shown_name(d.production, &d.instance_name);
    let gray = theme::SECONDARY;
    let v = &d.opened;
    let width = area.width.saturating_sub(4).clamp(1, 80).min(area.width);
    let inner = usize::from(width.saturating_sub(2)).max(1);
    let rows_of = |l: &Line| l.width().max(1).div_ceil(inner);
    // `centered` keeps a dialog two rows short of the screen; two more are its borders
    let room = usize::from(area.height.saturating_sub(4)).max(1);
    let cut = |text: String, style: Style| fit_spans(vec![Span::styled(text, style)], inner);

    let mut body = vec![Line::from(format!(" Delete the variable {}?", v.key))];
    if let Some(desc) = v.description.as_deref().filter(|s| !s.is_empty()) {
        body.push(cut(format!(" {desc}"), gray));
    }
    body.push(Line::default());
    if should_hide(&v.key) && !d.revealed {
        body.push(Line::styled(format!(" {HIDDEN}"), gray));
    } else {
        let value = v.value.as_deref().unwrap_or("");
        let all: Vec<&str> = value.lines().collect();
        body.extend(
            all.iter()
                .take(DELETE_VALUE_ROWS)
                .map(|l| cut(format!("   {l}"), Style::new())),
        );
        if all.len() > DELETE_VALUE_ROWS {
            body.push(Line::styled(
                format!("   … {} more lines", all.len() - DELETE_VALUE_ROWS),
                gray,
            ));
        }
    }
    let pinned = [
        Line::default(),
        Line::from(" DAGs that read it will fail or use their default."),
        Line::styled(" This can't be undone.", theme::WARNING),
    ];
    let mut budget = room.saturating_sub(pinned.iter().map(rows_of).sum());
    let mut lines: Vec<Line<'static>> = body
        .into_iter()
        .take_while(|l| {
            let fits = rows_of(l) <= budget;
            budget = budget.saturating_sub(rows_of(l));
            fits
        })
        .collect();
    lines.extend(pinned);
    let rows: usize = lines.iter().map(rows_of).sum();
    let rect = centered(area, width, rows.min(room) + 2);
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(boxed(
                &format!("Delete on {name}"),
                delete_hint(d),
                d.production,
            )),
        rect,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::Variable;
    use crate::logic::text_box::TextBox;
    use crate::model::ui::{EditStage, VariableDelete, VariableDialog, VariableField};
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use ratatui::style::Color;

    fn var(key: &str, value: &str, description: &str) -> Variable {
        Variable {
            key: key.into(),
            value: Some(value.into()),
            description: (!description.is_empty()).then(|| description.into()),
        }
    }

    fn dialog(production: bool, opened: Option<Variable>) -> VariableDialog {
        let (key, value, description) = match &opened {
            Some(v) => (
                v.key.clone(),
                v.value.clone().unwrap_or_default(),
                v.description.clone().unwrap_or_default(),
            ),
            None => Default::default(),
        };
        VariableDialog {
            instance: 0,
            instance_name: if production { "demo-prod" } else { "demo" }.into(),
            production,
            opened,
            loading: false,
            key: TextBox::one_line(&key),
            value: TextBox::multi_line(&value),
            description: TextBox::one_line(&description),
            focus: VariableField::Value,
            revealed: false,
            editor_warned: false,
            stage: EditStage::Editing,
            error: None,
            scroll: 0,
        }
    }

    fn draw_edit(d: &VariableDialog) -> String {
        render_to_string(80, 24, |f| render_variable_edit(f, f.area(), d))
    }

    fn delete(production: bool, value: &str) -> VariableDelete {
        VariableDelete {
            instance: 0,
            instance_name: if production { "demo-prod" } else { "demo" }.into(),
            production,
            opened: var("write_a", value, "the A"),
            revealed: false,
            sending: false,
        }
    }

    fn draw_delete(d: &VariableDelete) -> String {
        render_to_string(80, 24, |f| render_variable_delete(f, f.area(), d))
    }

    #[test]
    fn the_form_shows_the_three_labels_and_the_hint() {
        let out = draw_edit(&dialog(false, Some(var("write_a", "1", "the A"))));
        for s in [
            "Edit variable on demo",
            "key",
            "value",
            "description",
            "write_a",
            "the A",
            " ⇥ next field  ^E editor  ^S review  Esc cancel ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
    }

    #[test]
    fn an_add_is_titled_add() {
        let out = draw_edit(&dialog(false, None));
        assert!(out.contains("Add variable on demo"), "{out}");
    }

    #[test]
    fn loading_shows_asking_airflow_instead_of_the_fields() {
        let mut d = dialog(false, Some(var("write_a", "", "")));
        d.loading = true;
        let out = draw_edit(&d);
        assert!(out.contains("Asking Airflow…"), "{out}");
        assert!(!out.contains("description"), "{out}");
    }

    #[test]
    fn a_hidden_value_shows_dots_not_the_value() {
        let mut d = dialog(false, Some(var("write_api_key", "hunter2", "")));
        let out = draw_edit(&d);
        assert!(out.contains("••••••••  hidden · ^R shows"), "{out}");
        assert!(!out.contains("hunter2"), "{out}");
        d.revealed = true;
        let out = draw_edit(&d);
        assert!(out.contains("hunter2"), "{out}");
    }

    #[test]
    fn the_editor_warning_shows_once_flagged() {
        let mut d = dialog(false, Some(var("write_api_key", "x", "")));
        assert!(!draw_edit(&d).contains("Your editor may keep its own copy."));
        d.editor_warned = true;
        assert!(draw_edit(&d).contains("Your editor may keep its own copy."));
    }

    #[test]
    fn a_form_error_shows_in_red() {
        let mut d = dialog(false, None);
        d.error = Some("Type a key first.".into());
        let b = render_to_buffer(80, 24, |f| render_variable_edit(f, f.area(), &d));
        let (x, y) = find(&b, "Type a key first.");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn production_has_a_red_border_and_the_name_in_capitals() {
        let d = dialog(true, Some(var("write_a", "1", "")));
        let out = draw_edit(&d);
        assert!(out.contains("Edit variable on DEMO-PROD"), "{out}");
        let b = render_to_buffer(80, 24, |f| render_variable_edit(f, f.area(), &d));
        let (x, y) = find(&b, "Edit variable");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn a_long_value_scrolls_to_keep_the_cursor_line_in_view() {
        let text = (0..40)
            .map(|i| format!("line{i:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut d = dialog(false, Some(var("write_a", &text, "")));
        d.value = TextBox::multi_line(&text);
        for _ in 0..39 {
            d.value.down();
        }
        let out = draw_edit(&d);
        assert!(out.contains("line39") && !out.contains("line00"), "{out}");
        assert!(out.contains("description"), "{out}");
    }

    #[test]
    fn the_cursor_is_drawn_in_the_focused_box() {
        let mut d = dialog(false, Some(var("write_a", "abc", "")));
        d.value.end();
        let b = render_to_buffer(80, 24, |f| render_variable_edit(f, f.area(), &d));
        let (x, y) = find(&b, "abc");
        assert!(
            b[(x + 3, y)]
                .modifier
                .contains(ratatui::style::Modifier::REVERSED)
        );
        assert!(
            !b[(x, y)]
                .modifier
                .contains(ratatui::style::Modifier::REVERSED)
        );
    }

    fn find(b: &ratatui::buffer::Buffer, needle: &str) -> (u16, u16) {
        (0..b.area.height)
            .find_map(|y| {
                let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                row.find(needle)
                    .map(|at| (row[..at].chars().count() as u16, y))
            })
            .unwrap_or_else(|| panic!("{needle:?} not drawn"))
    }

    fn review_dialog(production: bool) -> VariableDialog {
        let mut d = dialog(production, Some(var("write_a", "old", "")));
        d.value = TextBox::multi_line("new");
        d.stage = EditStage::Review;
        d
    }

    #[test]
    fn the_review_shows_old_and_new_lines_and_both_notes() {
        let out = draw_edit(&review_dialog(false));
        for s in [
            "Save variable on demo",
            "write_a",
            "- old",
            "+ new",
            "Every DAG that reads it gets the new value at once.",
            "A value kept in a secrets backend wins over this one.",
            " y or ⏎ save  Esc back ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
    }

    #[test]
    fn the_review_colours_old_red_new_green_notes_gray() {
        let d = review_dialog(false);
        let b = render_to_buffer(100, 24, |f| render_variable_edit(f, f.area(), &d));
        assert_eq!(b[find(&b, "- old")].fg, Color::Red);
        assert_eq!(b[find(&b, "+ new")].fg, Color::Green);
        assert_eq!(b[find(&b, "Every DAG")].fg, Color::Indexed(244));
    }

    #[test]
    fn an_add_review_is_titled_add_and_production_uses_its_hint() {
        let mut d = dialog(true, None);
        d.key = TextBox::one_line("write_n");
        d.value = TextBox::multi_line("v");
        d.stage = EditStage::Review;
        let out = draw_edit(&d);
        assert!(out.contains("Add variable on DEMO-PROD"), "{out}");
        assert!(out.contains(" y save  any other key goes back "), "{out}");
    }

    #[test]
    fn a_hidden_value_changes_to_a_note_in_the_review() {
        let mut d = dialog(false, Some(var("write_token", "old-secret", "")));
        d.value = TextBox::multi_line("new-secret");
        d.stage = EditStage::Review;
        let out = draw_edit(&d);
        assert!(out.contains("value changed (hidden)"), "{out}");
        assert!(
            !out.contains("secret\n") && !out.contains("new-secret"),
            "{out}"
        );
    }

    #[test]
    fn nothing_changed_and_the_json_warning_show() {
        let mut d = dialog(false, Some(var("write_a", "{}", "")));
        d.stage = EditStage::Review;
        assert!(draw_edit(&d).contains("Nothing changed."));
        d.value = TextBox::multi_line("nope");
        assert!(draw_edit(&d).contains("The old value was JSON. The new one isn't."));
    }

    #[test]
    fn a_review_scrolled_past_the_end_still_shows_lines() {
        let text = (0..60)
            .map(|i| format!("row{i:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut d = review_dialog(false);
        d.value = TextBox::multi_line(&text);
        d.scroll = 10_000;
        let out = draw_edit(&d);
        assert!(out.contains("row59"), "{out}");
        assert!(out.contains("+ row"), "{out}");
    }

    #[test]
    fn sending_shows_its_body_and_hint() {
        let mut d = review_dialog(false);
        d.stage = EditStage::Sending;
        let out = draw_edit(&d);
        assert!(
            out.contains("Sending…") && out.contains(" Esc hides this "),
            "{out}"
        );
    }

    #[test]
    fn the_hints_follow_the_stage() {
        let mut d = review_dialog(false);
        assert_eq!(variable_hint(&d), " y or ⏎ save  Esc back ");
        d.production = true;
        assert_eq!(variable_hint(&d), " y save  any other key goes back ");
        d.stage = EditStage::Editing;
        assert_eq!(
            variable_hint(&d),
            " ⇥ next field  ^E editor  ^S review  Esc cancel "
        );
        d.stage = EditStage::Sending;
        assert_eq!(variable_hint(&d), " Esc hides this ");
    }

    #[test]
    fn the_delete_dialog_shows_the_key_the_value_and_the_warning() {
        let out = draw_delete(&delete(false, "one\ntwo"));
        for s in [
            "Delete on demo",
            "Delete the variable write_a?",
            "the A",
            "one",
            "two",
            "DAGs that read it will fail or use their default.",
            "This can't be undone.",
            " y or ⏎ delete  Esc cancel ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
    }

    #[test]
    fn the_delete_dialog_shows_five_value_lines_at_most() {
        let out = draw_delete(&delete(false, "v1\nv2\nv3\nv4\nv5\nv6\nv7"));
        assert!(out.contains("v5") && !out.contains("v6"), "{out}");
    }

    #[test]
    fn a_long_value_line_is_cut_and_the_warning_and_hint_still_show() {
        let value = format!("{{\"k\": \"{}\"}}", "x".repeat(2_000));
        let out = draw_delete(&delete(false, &value));
        for s in [
            "Delete the variable write_a?",
            "DAGs that read it will fail or use their default.",
            "This can't be undone.",
            " y or ⏎ delete  Esc cancel ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
        let cut: Vec<&str> = out.lines().filter(|l| l.contains("xxx")).collect();
        assert_eq!(cut.len(), 1, "{out}");
        assert!(cut[0].trim_end().ends_with("…│"), "{out}");
    }

    #[test]
    fn a_long_description_is_cut_and_the_value_and_warning_still_show() {
        let mut d = delete(true, "the value");
        d.opened.description = Some("why ".repeat(600));
        let out = draw_delete(&d);
        for s in [
            "Delete the variable write_a?",
            "the value",
            "This can't be undone.",
            " y delete  any other key cancels ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
        let cut: Vec<&str> = out.lines().filter(|l| l.contains("why")).collect();
        assert_eq!(cut.len(), 1, "{out}");
        assert!(cut[0].trim_end().ends_with("…│"), "{out}");
    }

    #[test]
    fn a_short_screen_keeps_the_warning_and_the_hint() {
        let out = render_to_string(80, 12, |f| {
            render_variable_delete(f, f.area(), &delete(false, "v1\nv2\nv3\nv4\nv5\nv6\nv7"))
        });
        for s in [
            "DAGs that read it will fail or use their default.",
            "This can't be undone.",
            " y or ⏎ delete  Esc cancel ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
    }

    #[test]
    fn the_delete_dialog_hides_a_secret_and_marks_production() {
        let mut d = delete(true, "hunter2");
        d.opened.key = "write_password".into();
        let out = draw_delete(&d);
        assert!(
            !out.contains("hunter2") && out.contains("••••••••"),
            "{out}"
        );
        assert!(out.contains("Delete on DEMO-PROD"), "{out}");
        assert!(out.contains(" y delete  any other key cancels "), "{out}");
        d.sending = true;
        assert_eq!(delete_hint(&d), " Esc hides this ");
    }
}
