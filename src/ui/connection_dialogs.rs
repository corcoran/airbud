//! The add, edit and delete dialogs for connections.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Clear, Paragraph, Wrap},
};

use crate::logic::conn_types::{name_of, sample};
use crate::logic::connection_edit::review;
use crate::model::ui::{ConnectionDelete, ConnectionDialog, ConnectionField, EditStage};
use crate::ui::dialogs::{around, centered, scrolled, window};
use crate::ui::edit_form::{
    FORM_HINT, LABEL_WIDTH, boxed, field_rows, head, review_spans, shown_name, text_line, text_room,
};
use crate::ui::frame::fit_spans;
use crate::ui::theme;

/// One-line fields above the extra box.
const ONE_LINE_FIELDS: usize = 8;

/// The narrowest form and panel side by side.
const FORM_MIN: u16 = 67;
const PANEL_MIN: u16 = 40;
const PANEL_MAX: u16 = 60;
/// Dialog width from which the sample panel sits beside the form: both boxes,
/// a column between them and a column at each side.
const PANEL_FROM: u16 = FORM_MIN + 1 + PANEL_MIN + 2;
const PICKER_HINT: &str = " ⏎ pick  Esc back ";
const TYPE_HINT: &str = " ⏎ pick type  ⇥ next field  ^S review  Esc cancel ";

/// The edit dialog's bottom hint for its stage. The keys box shows it too, trimmed.
pub fn connection_hint(d: &ConnectionDialog) -> &'static str {
    if d.picker.is_some() && !d.loading && d.stage == EditStage::Editing {
        return PICKER_HINT;
    }
    form_hint(d)
}

fn form_hint(d: &ConnectionDialog) -> &'static str {
    if d.loading {
        return " Esc cancel ";
    }
    match d.stage {
        EditStage::Editing if d.focus == ConnectionField::Type => TYPE_HINT,
        EditStage::Editing => FORM_HINT,
        EditStage::Review if d.production => " y save  any other key goes back ",
        EditStage::Review => " y or ⏎ save  Esc back ",
        EditStage::Sending => " Esc hides this ",
    }
}

/// The delete dialog's bottom hint. The keys box shows it too, trimmed.
pub fn connection_delete_hint(d: &ConnectionDelete) -> &'static str {
    if d.opened.is_none() {
        " Esc cancel "
    } else if d.sending {
        " Esc hides this "
    } else if d.production {
        " y delete  any other key cancels "
    } else {
        " y or ⏎ delete  Esc cancel "
    }
}

/// The password row: one dot per typed character, never the text.
fn password_row(d: &ConnectionDialog, focused: bool, room: usize) -> Line<'static> {
    let typed = d.password.text();
    let mut spans = vec![Span::raw(head("password", focused))];
    if typed.is_empty() {
        if focused {
            spans.push(Span::styled(
                " ",
                Style::new().add_modifier(Modifier::REVERSED),
            ));
        }
        if d.opened.is_some() {
            spans.push(Span::styled(
                "(blank keeps the current one)",
                theme::SECONDARY,
            ));
        }
    } else {
        let dots = "•".repeat(typed.chars().count());
        let cursor = focused.then(|| d.password.cursor().1);
        spans.extend(text_line(&dots, cursor, room));
    }
    Line::from(spans)
}

/// The name the type shows under: the picker's, then the built-in one, then the id.
fn type_name(d: &ConnectionDialog, id: &str) -> String {
    d.types
        .iter()
        .find(|t| t.id == id)
        .map(|t| t.name.clone())
        .or_else(|| name_of(id).map(String::from))
        .unwrap_or_else(|| id.to_string())
}

/// The type row: the id, then its name in gray.
fn type_row(d: &ConnectionDialog, focused: bool) -> Line<'static> {
    let id = d.conn_type.text();
    let mut spans = vec![Span::raw(head("type", focused))];
    if id.is_empty() {
        spans.push(Span::styled("⏎ picks a type", theme::SECONDARY));
    } else {
        let name = type_name(d, &id);
        spans.push(Span::raw(id.clone()));
        if name != id {
            spans.push(Span::styled(format!("  {name}"), theme::SECONDARY));
        }
    }
    Line::from(spans)
}

/// `text` cut to `room` chars, with a "…" where it was cut.
fn clipped(text: &str, room: usize) -> String {
    if text.chars().count() <= room {
        return text.to_string();
    }
    let mut out: String = text.chars().take(room.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// The sample panel beside the form, drawn over a cleared area.
fn render_panel(f: &mut Frame, rect: Rect, title: String, sample: &str) {
    let inner_w = usize::from(rect.width.saturating_sub(2));
    let inner_h = usize::from(rect.height.saturating_sub(2));
    let all: Vec<&str> = sample.lines().collect();
    let mut lines: Vec<Line<'static>> = if all.len() > inner_h {
        all.iter()
            .take(inner_h.saturating_sub(1))
            .map(|l| Line::from(format!(" {}", clipped(l, inner_w.saturating_sub(1)))))
            .collect()
    } else {
        all.iter()
            .map(|l| Line::from(format!(" {}", clipped(l, inner_w.saturating_sub(1)))))
            .collect()
    };
    if all.len() > inner_h {
        lines.push(Line::styled(" …", theme::SECONDARY));
    }
    f.render_widget(
        Paragraph::new(lines).block(
            Block::bordered()
                .border_style(theme::SECONDARY)
                .title(title),
        ),
        rect,
    );
}

/// The type picker over the dialog: names, with ids in gray, scrolled to the
/// selected row.
fn render_picker(f: &mut Frame, area: Rect, d: &ConnectionDialog, selected: usize) {
    let wide = d
        .types
        .iter()
        .map(|t| t.name.chars().count() + t.id.chars().count() + 2)
        .max()
        .unwrap_or(0);
    let width = u16::try_from(wide + 6)
        .unwrap_or(u16::MAX)
        .max(30)
        .min(area.width.saturating_sub(4).max(1))
        .min(area.width);
    let room = usize::from(area.height.saturating_sub(4)).max(1);
    let shown = d.types.len().min(room);
    d.picker_rows.set(shown);
    let inner = usize::from(width.saturating_sub(2));
    let rows: Vec<Line<'static>> = d
        .types
        .iter()
        .enumerate()
        .skip(window(d.types.len(), selected, shown).start)
        .take(shown)
        .map(|(i, t)| {
            let on = i == selected;
            let mark = if on { " ▸ " } else { "   " };
            let name = clipped(&t.name, inner.saturating_sub(4));
            let used = mark.chars().count() + name.chars().count();
            let id = clipped(&format!("  {}", t.id), inner.saturating_sub(used));
            let style = if on {
                Style::new().add_modifier(Modifier::BOLD)
            } else {
                Style::new()
            };
            Line::from(vec![
                Span::styled(format!("{mark}{name}"), style),
                Span::styled(id, theme::SECONDARY),
            ])
        })
        .collect();
    let rect = centered(area, width, shown + 2);
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(rows).block(boxed("Connection type", PICKER_HINT, d.production)),
        rect,
    );
}

pub fn render_connection_edit(f: &mut Frame, area: Rect, d: &ConnectionDialog) {
    let name = shown_name(d.production, &d.instance_name);
    let adding = d.opened.is_none();
    let title = match (d.stage, adding) {
        (EditStage::Editing, false) => format!("Edit connection on {name}"),
        (EditStage::Editing, true) | (_, true) => format!("Add connection on {name}"),
        (_, false) => format!("Save connection on {name}"),
    };
    let editing = !d.loading && d.stage == EditStage::Editing;
    let sample = editing
        .then(|| sample(&d.conn_type.text()))
        .flatten()
        .map(|s| (type_name(d, &d.conn_type.text()), s));
    let beside = sample.is_some() && area.width >= PANEL_FROM;
    let panel_w = if beside {
        area.width.saturating_sub(3 + FORM_MIN).min(PANEL_MAX)
    } else {
        0
    };
    let width = if beside {
        area.width.saturating_sub(3 + panel_w).min(96)
    } else {
        area.width.saturating_sub(4).clamp(1, 96).min(area.width)
    };
    // Without room for "^T inserts" in the panel's title, the note says it
    let full_title = sample
        .as_ref()
        .map(|(name, _)| format!(" Sample extra for {name}  ^T inserts "))
        .filter(|t| beside && t.chars().count() <= usize::from(panel_w.saturating_sub(2)));
    let note = sample.is_some() && full_title.is_none();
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
    if editing && d.editor_warned {
        pinned.insert(0, Line::default());
        pinned.insert(
            1,
            Line::styled(" Your editor may keep its own copy.", theme::WARNING),
        );
    }
    let mut focus = None;
    let mut review_body = false;
    let body: Vec<Line<'static>> = if d.loading {
        vec![Line::styled(" Asking Airflow…", theme::SECONDARY)]
    } else if d.stage == EditStage::Sending {
        vec![Line::from(" Sending…")]
    } else if d.stage == EditStage::Review {
        review_body = true;
        review(d.opened.as_ref(), &d.form(), d.extra_hidden())
            .iter()
            .map(review_spans)
            .collect()
    } else {
        let text_room = text_room(inner);
        let pinned_rows: usize = pinned.iter().map(rows_of).sum();
        let extra_rows = room
            .saturating_sub(ONE_LINE_FIELDS + usize::from(note) + pinned_rows)
            .max(1);
        let on = |field| d.focus == field;
        let mut lines: Vec<Line<'static>> = Vec::new();
        let mut add = |lines: &mut Vec<Line<'static>>, field, rows: Vec<Line<'static>>| {
            if on(field) {
                focus = Some(lines.len());
            }
            lines.extend(rows);
        };
        let one = |label, field, b| field_rows(label, on(field), b, false, 1, text_room);
        add(
            &mut lines,
            ConnectionField::Id,
            one("id", ConnectionField::Id, &d.id),
        );
        add(
            &mut lines,
            ConnectionField::Type,
            vec![type_row(d, on(ConnectionField::Type))],
        );
        add(
            &mut lines,
            ConnectionField::Host,
            one("host", ConnectionField::Host, &d.host),
        );
        add(
            &mut lines,
            ConnectionField::Schema,
            one("schema", ConnectionField::Schema, &d.schema),
        );
        add(
            &mut lines,
            ConnectionField::Login,
            one("login", ConnectionField::Login, &d.login),
        );
        add(
            &mut lines,
            ConnectionField::Password,
            vec![password_row(d, on(ConnectionField::Password), text_room)],
        );
        add(
            &mut lines,
            ConnectionField::Port,
            one("port", ConnectionField::Port, &d.port),
        );
        add(
            &mut lines,
            ConnectionField::Description,
            one("description", ConnectionField::Description, &d.description),
        );
        add(
            &mut lines,
            ConnectionField::Extra,
            field_rows(
                "extra",
                on(ConnectionField::Extra),
                &d.extra,
                d.extra_hidden(),
                extra_rows,
                text_room,
            ),
        );
        if note {
            lines.push(Line::styled(
                format!("{}^T inserts a sample extra", " ".repeat(LABEL_WIDTH + 6)),
                theme::SECONDARY,
            ));
        }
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
    let sample_rows = match &sample {
        Some((_, text)) if beside => text.lines().count(),
        _ => 0,
    };
    // Both boxes share one height and the cleared span covers the column between them
    let span = if beside { width + 1 + panel_w } else { width };
    let mut rect = centered(area, span, rows.max(sample_rows).min(room) + 2);
    f.render_widget(Clear, rect);
    rect.width = width;
    f.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(boxed(&title, form_hint(d), d.production)),
        rect,
    );
    if let (true, Some((name, text))) = (beside, sample) {
        let panel = Rect {
            x: rect.x + width + 1,
            width: panel_w,
            ..rect
        };
        let title = full_title.unwrap_or_else(|| format!(" Sample extra for {name} "));
        render_panel(f, panel, title, text);
    }
    if let Some(selected) = d.picker
        && editing
    {
        render_picker(f, area, d, selected);
    }
}

pub fn render_connection_delete(f: &mut Frame, area: Rect, d: &ConnectionDelete) {
    let name = shown_name(d.production, &d.instance_name);
    let width = area.width.saturating_sub(4).clamp(1, 80).min(area.width);
    let inner = usize::from(width.saturating_sub(2)).max(1);
    let rows_of = |l: &Line| l.width().max(1).div_ceil(inner);
    // `centered` keeps a dialog two rows short of the screen; two more are its borders
    let room = usize::from(area.height.saturating_sub(4)).max(1);

    let mut body = Vec::new();
    let mut pinned = Vec::new();
    if let Some(c) = &d.opened {
        body.push(Line::from(format!(
            " Delete the connection {}?",
            c.connection_id
        )));
        body.push(Line::default());
        for (label, value) in [
            ("type", Some(c.conn_type.as_str())),
            ("host", c.host.as_deref()),
            ("login", c.login.as_deref()),
        ] {
            if let Some(v) = value.filter(|v| !v.is_empty()) {
                body.push(fit_spans(
                    vec![Span::raw(format!("   {label}  {v}"))],
                    inner,
                ));
            }
        }
        pinned = vec![
            Line::default(),
            Line::from(" Tasks that use it will fail."),
            Line::styled(" This can't be undone.", theme::WARNING),
        ];
    } else {
        body.push(Line::styled(" Asking Airflow…", theme::SECONDARY));
    }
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
                connection_delete_hint(d),
                d.production,
            )),
        rect,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::Connection;
    use crate::logic::text_box::TextBox;
    use crate::model::ui::{ConnectionDelete, ConnectionDialog, ConnectionField, EditStage};
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use ratatui::style::Color;

    fn conn() -> Connection {
        Connection {
            connection_id: "write_c".into(),
            conn_type: "postgres".into(),
            host: Some("a".into()),
            schema: Some("db".into()),
            login: Some("me".into()),
            port: Some(5432),
            description: Some("the C".into()),
            extra: None,
        }
    }

    fn dialog(production: bool, opened: Option<Connection>) -> ConnectionDialog {
        let c = opened.clone().unwrap_or_else(|| Connection {
            connection_id: String::new(),
            conn_type: String::new(),
            host: None,
            schema: None,
            login: None,
            port: None,
            description: None,
            extra: None,
        });
        let one = |s: &Option<String>| TextBox::one_line(s.as_deref().unwrap_or(""));
        ConnectionDialog {
            instance: 0,
            instance_name: if production { "demo-prod" } else { "demo" }.into(),
            production,
            loading: false,
            id: TextBox::one_line(&c.connection_id),
            conn_type: TextBox::one_line(&c.conn_type),
            host: one(&c.host),
            schema: one(&c.schema),
            login: one(&c.login),
            password: TextBox::one_line(""),
            port: TextBox::one_line(&c.port.map(|p| p.to_string()).unwrap_or_default()),
            description: one(&c.description),
            extra: TextBox::multi_line(c.extra.as_deref().unwrap_or("")),
            types: Vec::new(),
            picker: None,
            picker_rows: std::cell::Cell::new(0),
            focus: ConnectionField::Host,
            revealed: false,
            editor_warned: false,
            stage: EditStage::Editing,
            error: None,
            scroll: 0,
            opened,
        }
    }

    fn draw(d: &ConnectionDialog) -> String {
        render_to_string(90, 30, |f| render_connection_edit(f, f.area(), d))
    }

    fn delete(production: bool, opened: Option<Connection>) -> ConnectionDelete {
        ConnectionDelete {
            instance: 0,
            instance_name: if production { "demo-prod" } else { "demo" }.into(),
            production,
            id: "write_c".into(),
            opened,
            sending: false,
        }
    }

    fn draw_delete(d: &ConnectionDelete) -> String {
        render_to_string(80, 24, |f| render_connection_delete(f, f.area(), d))
    }

    #[test]
    fn the_form_shows_the_nine_labels_and_the_hint() {
        let out = draw(&dialog(false, Some(conn())));
        for s in [
            "Edit connection on demo",
            "id",
            "type",
            "host",
            "schema",
            "login",
            "password",
            "port",
            "description",
            "extra",
            "write_c",
            "postgres",
            "5432",
            " ⇥ next field  ^E editor  ^S review  Esc cancel ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
        assert!(
            draw(&dialog(false, None)).contains("Add connection on demo"),
            "add title"
        );
    }

    #[test]
    fn a_typed_password_shows_as_dots() {
        let mut d = dialog(false, Some(conn()));
        d.password = TextBox::one_line("abc");
        let out = draw(&d);
        assert!(out.contains("•••"), "{out}");
        assert!(!out.contains("abc"), "{out}");
    }

    #[test]
    fn an_empty_password_on_an_edit_says_blank_keeps_it() {
        let out = draw(&dialog(false, Some(conn())));
        assert!(out.contains("(blank keeps the current one)"), "{out}");
        let b = render_to_buffer(90, 30, |f| {
            render_connection_edit(f, f.area(), &dialog(false, Some(conn())))
        });
        let row: Vec<String> = (0..b.area.height)
            .map(|y| (0..b.area.width).map(|x| b[(x, y)].symbol()).collect())
            .collect();
        let y = row.iter().position(|r| r.contains("(blank")).unwrap();
        let x = row[y].find("(blank").unwrap();
        let x = row[y][..x].chars().count() as u16;
        assert_eq!(b[(x, y as u16)].fg, Color::Indexed(244));
        assert!(
            !draw(&dialog(false, None)).contains("(blank keeps"),
            "an add has no current password"
        );
    }

    #[test]
    fn a_hidden_extra_shows_dots_and_the_secret_never_appears() {
        let mut opened = conn();
        opened.extra = Some("{\"token\":\"hunter2\"}".into());
        let mut d = dialog(false, Some(opened));
        let out = draw(&d);
        assert!(out.contains("••••••••  hidden · ^R shows"), "{out}");
        assert!(!out.contains("hunter2"), "{out}");
        d.revealed = true;
        assert!(draw(&d).contains("hunter2"));
    }

    #[test]
    fn the_editor_warning_shows_once_flagged() {
        let mut d = dialog(false, Some(conn()));
        assert!(!draw(&d).contains("Your editor may keep its own copy."));
        d.editor_warned = true;
        assert!(draw(&d).contains("Your editor may keep its own copy."));
    }

    #[test]
    fn loading_shows_asking_airflow_instead_of_the_fields() {
        let mut d = dialog(false, Some(conn()));
        d.loading = true;
        let out = draw(&d);
        assert!(out.contains("Asking Airflow…"), "{out}");
        assert!(!out.contains("schema"), "{out}");
        assert!(out.contains(" Esc cancel "), "{out}");
    }

    #[test]
    fn a_form_error_shows_in_red() {
        let mut d = dialog(false, None);
        d.error = Some("Type an id first.".into());
        let b = render_to_buffer(90, 30, |f| render_connection_edit(f, f.area(), &d));
        let y = (0..b.area.height)
            .find(|&y| {
                (0..b.area.width)
                    .map(|x| b[(x, y)].symbol())
                    .collect::<String>()
                    .contains("Type an id first.")
            })
            .expect("error drawn");
        let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
        let x = row[..row.find("Type").unwrap()].chars().count() as u16;
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn a_long_extra_scrolls_to_keep_the_cursor_line_in_view() {
        let text = (0..40)
            .map(|i| format!("line{i:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut opened = conn();
        opened.extra = Some(text.clone());
        let mut d = dialog(false, Some(opened));
        d.revealed = true;
        d.focus = ConnectionField::Extra;
        for _ in 0..39 {
            d.extra.down();
        }
        let out = render_to_string(90, 24, |f| render_connection_edit(f, f.area(), &d));
        assert!(out.contains("line39") && !out.contains("line00"), "{out}");
        assert!(out.contains("login"), "{out}");
    }

    fn review_dialog(production: bool) -> ConnectionDialog {
        let mut d = dialog(production, Some(conn()));
        d.host = TextBox::one_line("b");
        d.password = TextBox::one_line("s3cretpw");
        d.stage = EditStage::Review;
        d
    }

    #[test]
    fn the_review_lists_changes_the_password_line_and_the_note() {
        let out = draw(&review_dialog(false));
        for s in [
            "Save connection on demo",
            "write_c",
            "host  a → b",
            "password  a new one is set",
            "A connection kept in a secrets backend wins over this one.",
            " y or ⏎ save  Esc back ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
        assert!(!out.contains("s3cretpw"), "{out}");
    }

    #[test]
    fn a_hidden_extra_that_changed_is_one_line_in_the_review() {
        let mut opened = conn();
        opened.extra = Some("{\"token\":\"hunter2\"}".into());
        let mut d = dialog(false, Some(opened));
        d.extra = TextBox::multi_line("{\"token\":\"n3wtoken\"}");
        d.stage = EditStage::Review;
        let out = draw(&d);
        assert!(out.contains("extra  changed (hidden)"), "{out}");
        assert!(
            !out.contains("hunter2") && !out.contains("n3wtoken"),
            "{out}"
        );
    }

    #[test]
    fn a_shown_extra_lists_old_and_new_lines_in_colour() {
        let mut opened = conn();
        opened.extra = Some("old".into());
        let mut d = dialog(false, Some(opened));
        d.revealed = true;
        d.extra = TextBox::multi_line("new");
        d.stage = EditStage::Review;
        let b = render_to_buffer(90, 30, |f| render_connection_edit(f, f.area(), &d));
        let at = |needle: &str| {
            (0..b.area.height)
                .find_map(|y| {
                    let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                    row.find(needle)
                        .map(|i| (row[..i].chars().count() as u16, y))
                })
                .unwrap_or_else(|| panic!("{needle} not drawn"))
        };
        assert_eq!(b[at("- old")].fg, Color::Red);
        assert_eq!(b[at("+ new")].fg, Color::Green);
        assert_eq!(b[at("A connection kept")].fg, Color::Indexed(244));
    }

    #[test]
    fn nothing_changed_and_an_empty_side() {
        let mut d = dialog(false, Some(conn()));
        d.stage = EditStage::Review;
        assert!(draw(&d).contains("Nothing changed."));
        d.host = TextBox::one_line("");
        assert!(draw(&d).contains("host  a → (empty)"), "{}", draw(&d));
    }

    #[test]
    fn an_add_review_shows_new_values_only() {
        let mut d = dialog(false, None);
        d.id = TextBox::one_line("write_n");
        d.host = TextBox::one_line("h");
        d.password = TextBox::one_line("pw");
        d.stage = EditStage::Review;
        let out = draw(&d);
        assert!(out.contains("Add connection on demo"), "{out}");
        assert!(out.contains("host  h") && !out.contains("→"), "{out}");
        assert!(out.contains("password  set"), "{out}");
    }

    #[test]
    fn production_has_a_red_border_and_the_name_in_capitals() {
        let d = dialog(true, Some(conn()));
        let out = draw(&d);
        assert!(out.contains("Edit connection on DEMO-PROD"), "{out}");
        let b = render_to_buffer(90, 30, |f| render_connection_edit(f, f.area(), &d));
        let y = (0..b.area.height)
            .find(|&y| {
                (0..b.area.width)
                    .map(|x| b[(x, y)].symbol())
                    .collect::<String>()
                    .contains("Edit connection")
            })
            .unwrap();
        let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
        let x = row[..row.find("Edit").unwrap()].chars().count() as u16;
        assert_eq!(b[(x, y)].fg, Color::Red);
        let mut r = d;
        r.stage = EditStage::Review;
        assert!(draw(&r).contains(" y save  any other key goes back "));
    }

    #[test]
    fn sending_shows_its_body_and_hint() {
        let mut d = review_dialog(false);
        d.stage = EditStage::Sending;
        let out = draw(&d);
        assert!(
            out.contains("Sending…") && out.contains(" Esc hides this "),
            "{out}"
        );
    }

    #[test]
    fn the_hints_follow_the_stage() {
        let mut d = review_dialog(false);
        assert_eq!(connection_hint(&d), " y or ⏎ save  Esc back ");
        d.production = true;
        assert_eq!(connection_hint(&d), " y save  any other key goes back ");
        d.stage = EditStage::Editing;
        assert_eq!(
            connection_hint(&d),
            " ⇥ next field  ^E editor  ^S review  Esc cancel "
        );
        d.stage = EditStage::Sending;
        assert_eq!(connection_hint(&d), " Esc hides this ");
        d.loading = true;
        assert_eq!(connection_hint(&d), " Esc cancel ");
    }

    fn typed_dialog(conn_type: &str) -> ConnectionDialog {
        let mut d = dialog(false, None);
        d.conn_type = TextBox::one_line(conn_type);
        d.types = crate::logic::conn_types::type_list([]);
        d
    }

    fn find_cell(b: &ratatui::buffer::Buffer, needle: &str) -> (u16, u16) {
        (0..b.area.height)
            .find_map(|y| {
                let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                row.find(needle)
                    .map(|i| (row[..i].chars().count() as u16, y))
            })
            .unwrap_or_else(|| panic!("{needle} not drawn"))
    }

    #[test]
    fn the_type_field_shows_id_and_name() {
        let d = typed_dialog("aws");
        let b = render_to_buffer(90, 30, |f| render_connection_edit(f, f.area(), &d));
        let out = draw(&d);
        assert!(out.contains("aws  Amazon Web Services"), "{out}");
        let at = find_cell(&b, "Amazon Web Services");
        assert_eq!(b[at].fg, Color::Indexed(244));
        let at = find_cell(&b, "aws");
        assert_ne!(b[at].fg, Color::Indexed(244));
        assert!(draw(&typed_dialog("")).contains("⏎ picks a type"));
        let custom = draw(&typed_dialog("custom_y"));
        assert!(custom.contains("custom_y"), "{custom}");
    }

    #[test]
    fn the_hint_names_the_picker_on_the_type_field() {
        let mut d = typed_dialog("aws");
        d.focus = ConnectionField::Type;
        let want = " ⏎ pick type  ⇥ next field  ^S review  Esc cancel ";
        assert_eq!(connection_hint(&d), want);
        assert!(draw(&d).contains(want), "{}", draw(&d));
        d.focus = ConnectionField::Host;
        assert!(draw(&d).contains(" ⇥ next field  ^E editor  ^S review  Esc cancel "));
    }

    #[test]
    fn the_picker_lists_names_and_ids() {
        let mut d = typed_dialog("aws");
        d.picker = d.types.iter().position(|t| t.id == "aws");
        let out = draw(&d);
        for s in [
            "Connection type",
            "Amazon Web Services",
            "⏎ pick  Esc back",
            "Amazon Redshift",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
        let b = render_to_buffer(90, 30, |f| render_connection_edit(f, f.area(), &d));
        let (x, y) = find_cell(&b, "Amazon Web Services");
        assert_eq!(b[(x - 2, y)].symbol(), "▸");
        let row: String = (0..90).map(|x| b[(x, y)].symbol()).collect();
        let id_at = row.find("aws").unwrap();
        let id_x = row[..id_at].chars().count() as u16;
        assert_eq!(b[(id_x, y)].fg, Color::Indexed(244));
        assert!(d.picker_rows.get() > 0);
    }

    #[test]
    fn the_picker_keeps_the_selection_visible() {
        let mut d = typed_dialog("");
        d.picker = Some(40);
        let out = render_to_string(100, 24, |f| render_connection_edit(f, f.area(), &d));
        assert!(out.contains(&d.types[40].name), "{out}");
        assert!(!out.contains(&d.types[0].name), "{out}");
    }

    #[test]
    fn the_panel_shows_from_110_columns() {
        let d = typed_dialog("aws");
        let wide = render_to_string(110, 30, |f| render_connection_edit(f, f.area(), &d));
        assert!(
            wide.contains("Sample extra for Amazon Web Services"),
            "{wide}"
        );
        assert!(wide.contains("\"region_name\""), "{wide}");
        // A 40-column panel has no room for "^T inserts" in its title
        assert!(wide.contains("^T inserts a sample extra"), "{wide}");
        let narrow = render_to_string(109, 30, |f| render_connection_edit(f, f.area(), &d));
        assert!(!narrow.contains("Sample extra for"), "{narrow}");
        assert!(!narrow.contains("\"region_name\""), "{narrow}");
        assert!(narrow.contains("^T inserts a sample extra"), "{narrow}");
        let none = typed_dialog("http");
        for w in [110, 109] {
            let out = render_to_string(w, 30, |f| render_connection_edit(f, f.area(), &none));
            assert!(
                !out.contains("Sample extra for") && !out.contains("^T inserts"),
                "{out}"
            );
        }
    }

    #[test]
    fn a_sample_taller_than_the_screen_is_cut_with_an_ellipsis() {
        let d = typed_dialog("google_cloud_platform");
        let out = render_to_string(120, 14, |f| render_connection_edit(f, f.area(), &d));
        assert!(out.contains("Sample extra for"), "{out}");
        assert!(out.contains('…'), "{out}");
    }

    #[test]
    fn the_panel_shows_the_whole_sample_beside_a_short_form() {
        let d = typed_dialog("aws");
        let out = render_to_string(130, 40, |f| render_connection_edit(f, f.area(), &d));
        assert!(out.contains("\"endpoint_url\""), "{out}");
        assert!(!out.contains('…'), "{out}");
    }

    /// The widths of the form and the panel, read from their top corners.
    fn box_widths(b: &ratatui::buffer::Buffer) -> (u16, u16) {
        let (_, y) = find_cell(b, "Sample extra for");
        let corners: Vec<u16> = (0..b.area.width)
            .filter(|&x| matches!(b[(x, y)].symbol(), "┌" | "┐"))
            .collect();
        assert_eq!(corners.len(), 4, "{corners:?}");
        (corners[1] - corners[0] + 1, corners[3] - corners[2] + 1)
    }

    #[test]
    fn the_form_keeps_67_columns_beside_the_panel() {
        let d = typed_dialog("aws");
        for (w, form, panel) in [(110, 67, 40), (120, 67, 50), (130, 67, 60), (159, 96, 60)] {
            let b = render_to_buffer(w, 30, |f| render_connection_edit(f, f.area(), &d));
            assert_eq!(box_widths(&b), (form, panel), "at {w} columns");
        }
    }

    #[test]
    fn a_field_beside_the_panel_shows_45_characters_at_120_columns() {
        let mut d = typed_dialog("aws");
        d.host = TextBox::one_line(&"x".repeat(80));
        d.focus = ConnectionField::Id;
        let out = render_to_string(120, 30, |f| render_connection_edit(f, f.area(), &d));
        assert!(out.contains("Sample extra for"), "{out}");
        assert!(out.contains(&"x".repeat(45)), "{out}");
    }

    #[test]
    fn the_note_shows_when_the_panel_title_has_no_room_for_t() {
        let d = typed_dialog("aws");
        let cut = render_to_string(120, 30, |f| render_connection_edit(f, f.area(), &d));
        assert!(
            cut.contains(" Sample extra for Amazon Web Services "),
            "{cut}"
        );
        assert!(!cut.contains("Amazon Web Services  ^T"), "{cut}");
        assert!(cut.contains("^T inserts a sample extra"), "{cut}");
        let full = render_to_string(130, 30, |f| render_connection_edit(f, f.area(), &d));
        assert!(
            full.contains("Sample extra for Amazon Web Services  ^T inserts"),
            "{full}"
        );
        assert!(!full.contains("^T inserts a sample extra"), "{full}");
    }

    #[test]
    fn the_column_between_form_and_panel_is_cleared() {
        let d = typed_dialog("aws");
        let b = render_to_buffer(128, 30, |f| {
            let area = f.area();
            for y in 0..area.height {
                for x in 0..area.width {
                    f.buffer_mut()[(x, y)].set_symbol("e");
                }
            }
            render_connection_edit(f, area, &d);
        });
        let (x, top) = find_cell(&b, "Sample extra for");
        let panel = (0..x).rev().find(|&x| b[(x, top)].symbol() == "┌").unwrap();
        let gap = panel - 1;
        assert_eq!(b[(gap - 1, top)].symbol(), "┐");
        let bottom = (top..b.area.height)
            .find(|&y| b[(panel, y)].symbol() == "└")
            .unwrap();
        assert!(bottom > top + 2);
        for y in top..=bottom {
            assert_eq!(b[(gap, y)].symbol(), " ", "row {y}");
        }
    }

    #[test]
    fn the_delete_dialog_shows_the_id_the_facts_and_the_warnings() {
        let out = draw_delete(&delete(false, Some(conn())));
        for s in [
            "Delete on demo",
            "Delete the connection write_c?",
            "type  postgres",
            "host  a",
            "login  me",
            "Tasks that use it will fail.",
            "This can't be undone.",
            " y or ⏎ delete  Esc cancel ",
        ] {
            assert!(out.contains(s), "{s}\n{out}");
        }
    }

    #[test]
    fn the_delete_dialog_skips_empty_facts_and_marks_production() {
        let mut c = conn();
        c.host = None;
        c.login = Some(String::new());
        let mut d = delete(true, Some(c));
        let out = draw_delete(&d);
        assert!(!out.contains("host  ") && !out.contains("login  "), "{out}");
        assert!(out.contains("Delete on DEMO-PROD"), "{out}");
        assert!(out.contains(" y delete  any other key cancels "), "{out}");
        d.sending = true;
        assert_eq!(connection_delete_hint(&d), " Esc hides this ");
    }

    #[test]
    fn the_delete_dialog_says_asking_airflow_while_loading() {
        let d = delete(false, None);
        let out = draw_delete(&d);
        assert!(out.contains("Asking Airflow…"), "{out}");
        assert!(!out.contains("This can't be undone."), "{out}");
        assert_eq!(connection_delete_hint(&d), " Esc cancel ");
    }
}
