//! The connections screen and its detail view. Frame, tabs and column
//! helpers come from `variables`.

use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Style,
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::airflow::types::Connection;
use crate::logic::varconn::{HIDDEN, connection_rows, host_port, one_line};
use crate::model::{Detail, Loaded, Model, Screen};
use crate::ui::theme;
use crate::ui::variables::{
    hidden_style, loading, message, render_note, row, selected_line, window_offset,
};

/// Said under the list: Airflow's API only knows connections it stores itself.
const BACKEND_NOTE: &str =
    "Anything kept in a secrets backend (for example AWS Secrets Manager) doesn't show up here";

/// Width of the label column in the detail view.
const LABEL: usize = 12;

/// `Connections · 4`, or `Connections ▸ id` in the detail view, and `loading…` at the right.
pub fn title(model: &Model) -> (Line<'static>, Option<Line<'static>>) {
    let state = &model.varconn;
    if let Some(Detail::Connection { id, .. }) = &state.detail {
        return (Line::raw(format!("Connections ▸ {}", one_line(id))), None);
    }
    let text = match state.connection_count() {
        Some(n) => format!("Connections · {n}"),
        None => "Connections".to_string(),
    };
    (
        Line::raw(text),
        loading(matches!(state.connections, Loaded::Loading)),
    )
}

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let Screen::Connections { selected } = *model.nav.base() else {
        return;
    };
    let state = &model.varconn;
    let body = area;
    if let Some(Detail::Connection {
        connection,
        revealed,
        scroll,
        ..
    }) = &state.detail
    {
        render_detail(f, body, model, connection, *revealed, *scroll);
        return;
    }
    let Loaded::Ready(connections) = &state.connections else {
        f.render_widget(
            Paragraph::new(message(model, &state.connections, "connections")),
            body,
        );
        return;
    };
    let body = render_note(f, body, BACKEND_NOTE);
    let [titles, list] = Layout::vertical([Constraint::Length(1), Constraint::Min(0)]).areas(body);
    if connections.is_empty() {
        f.render_widget(
            Paragraph::new(Line::styled(" No connections.", theme::SECONDARY)),
            list,
        );
        return;
    }
    let width = usize::from(area.width).saturating_sub(1);
    let [id_w, type_w, host_w, login_w] = columns(connections, width);
    let title = format!(
        " {:<id_w$}  {:<type_w$}  {:<host_w$}  login",
        "conn id", "type", "host"
    );
    f.render_widget(
        Paragraph::new(Line::styled(title, theme::SECONDARY)),
        titles,
    );
    let offset = window_offset(state, selected, connections.len(), list.height);
    let lines: Vec<Line> = connections
        .iter()
        .enumerate()
        .skip(offset)
        .take(usize::from(list.height))
        .map(|(i, c)| {
            let line = row(
                [
                    (one_line(&c.connection_id), Style::default()),
                    (one_line(&c.conn_type), Style::default()),
                    (
                        one_line(&host_port(c.host.as_deref(), c.port)),
                        Style::default(),
                    ),
                    (
                        c.login
                            .as_deref()
                            .map_or_else(|| crate::logic::varconn::NONE.to_string(), one_line),
                        Style::default(),
                    ),
                ],
                [id_w, type_w, host_w, login_w],
                width,
            );
            if i == selected {
                selected_line(line)
            } else {
                line
            }
        })
        .collect();
    f.render_widget(Paragraph::new(lines), list);
}

fn render_detail(
    f: &mut Frame,
    body: Rect,
    model: &Model,
    connection: &Loaded<Connection>,
    revealed: bool,
    scroll: usize,
) {
    let Loaded::Ready(connection) = connection else {
        f.render_widget(
            Paragraph::new(message(model, connection, "this connection")),
            body,
        );
        return;
    };
    let rows = connection_rows(connection, revealed);
    let room = usize::from(body.height);
    model.varconn.height.set(room);
    let scroll = scroll.min(rows.len().saturating_sub(room));
    let lines: Vec<Line> = rows
        .into_iter()
        .skip(scroll)
        .take(room)
        .map(|(label, text)| {
            let style = if text == HIDDEN {
                hidden_style(&text)
            } else {
                Style::default()
            };
            Line::from(vec![
                Span::styled(format!(" {label:<LABEL$}"), theme::SECONDARY),
                Span::styled(text, style),
            ])
        })
        .collect();
    f.render_widget(Paragraph::new(lines), body);
}

/// Widths of the id, type, host and login columns. Host takes the room left over.
fn columns(connections: &[Connection], width: usize) -> [usize; 4] {
    let longest = |f: fn(&Connection) -> usize| connections.iter().map(f).max().unwrap_or(0);
    let id = longest(|c| one_line(&c.connection_id).chars().count()).clamp(7, 24);
    let kind = longest(|c| one_line(&c.conn_type).chars().count()).clamp(4, 14);
    let login = longest(|c| {
        c.login
            .as_deref()
            .map_or(1, |l| one_line(l).chars().count())
    })
    .clamp(5, 16);
    let fixed = 1 + id + 2 + kind + 2 + 2 + login;
    let host = width.saturating_sub(fixed).max(8);
    [id, kind, host, login]
}

#[cfg(test)]
mod tests {
    use crate::airflow::types::Connection;
    use crate::config::Config;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::Model;
    use crate::services::instance::{RequestKey, Response, ResponseBody};
    use crate::ui::testing::render_to_string;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn connection(id: &str, kind: &str, host: Option<&str>, extra: Option<&str>) -> Connection {
        Connection {
            connection_id: id.into(),
            conn_type: kind.into(),
            host: host.map(Into::into),
            schema: Some("analytics".into()),
            login: (kind == "postgres").then(|| "etl_user".into()),
            port: (kind == "postgres").then_some(5432),
            description: None,
            extra: extra.map(Into::into),
        }
    }

    fn send(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn key(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn sample() -> Model {
        let yaml = "instances:\n  - name: production\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.instances[0].last_refreshed = Some(m.now);
        key(&mut m, KeyCode::Char('4'));
        send(
            &mut m,
            ResponseBody::Connections(vec![
                connection(
                    "warehouse",
                    "postgres",
                    Some("warehouse.demo.example"),
                    None,
                ),
                connection(
                    "notify_http",
                    "http",
                    Some("https://hooks.demo.example"),
                    None,
                ),
                connection("aws_default", "aws", None, None),
            ]),
        );
        m
    }

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
    }

    #[test]
    fn connections_snapshot() {
        insta::assert_snapshot!(draw(&sample(), 100, 20));
    }

    #[test]
    fn the_list_has_no_password_column() {
        let out = draw(&sample(), 100, 20);
        assert!(!out.contains("password"), "{out}");
        assert!(!out.contains("can't be read"), "{out}");
        let mut m = sample();
        key(&mut m, KeyCode::Enter);
        send(
            &mut m,
            ResponseBody::Connection(Box::new(connection("warehouse", "postgres", None, None))),
        );
        assert!(draw(&m, 100, 24).contains("can't be read"));
    }

    #[test]
    fn the_backend_limit_is_stated_and_the_host_shows_its_port() {
        let out = draw(&sample(), 100, 20);
        assert!(
            out.contains(
                "Anything kept in a secrets backend (for example AWS Secrets Manager) doesn't show up here"
            ),
            "{out}"
        );
        assert!(out.contains("warehouse.demo.example:5432"), "{out}");
    }

    #[test]
    fn the_backend_note_wraps_on_a_narrow_screen_instead_of_being_cut() {
        let out = draw(&sample(), 80, 22);
        assert!(out.contains("Secrets Manager"), "{out}");
        assert!(
            out.lines()
                .any(|l| l.contains("show up here") && !l.contains("Secrets")),
            "{out}"
        );
    }

    #[test]
    fn the_backend_note_wraps_inside_the_padding_at_80_columns() {
        for width in [80, 60, 45] {
            let out = draw(&sample(), width, 22);
            let (note, padded) = crate::ui::variables::tests::note_at(&out, "Anything kept");
            assert!(padded, "{out}");
            assert_eq!(
                note,
                "Anything kept in a secrets backend (for example AWS Secrets Manager) doesn't show up here",
                "{out}"
            );
        }
    }

    #[test]
    fn connection_extra_hidden_until_revealed() {
        let mut m = sample();
        key(&mut m, KeyCode::Enter);
        send(
            &mut m,
            ResponseBody::Connection(Box::new(connection(
                "warehouse",
                "postgres",
                Some("warehouse.demo.example"),
                Some(r#"{"sslmode": "require"}"#),
            ))),
        );
        let out = draw(&m, 100, 24);
        assert!(out.contains("Connections ▸ warehouse"), "{out}");
        for field in ["etl_user", "5432", "analytics", "postgres", "can't be read"] {
            assert!(out.contains(field), "{field} in\n{out}");
        }
        assert!(out.contains("*** hidden · r reveals"), "{out}");
        assert!(!out.contains("sslmode"), "{out}");
        key(&mut m, KeyCode::Char('r'));
        let out = draw(&m, 100, 24);
        assert!(out.contains("\"sslmode\": \"require\""), "{out}");
        assert!(!out.contains("*** hidden"), "{out}");
    }

    #[test]
    fn a_connection_field_cannot_send_terminal_escapes() {
        let mut m = sample();
        key(&mut m, KeyCode::Enter);
        let mut c = connection(
            "warehouse",
            "postgres",
            Some("h\x1b[2Jost"),
            Some("a\x1b[2J\nb"),
        );
        c.login = Some("lo\x07gin".into());
        send(&mut m, ResponseBody::Connection(Box::new(c)));
        key(&mut m, KeyCode::Char('r'));
        let out = draw(&m, 100, 24);
        assert!(!out.contains('\x1b') && !out.contains('\x07'), "{out:?}");
        assert!(out.contains("host"), "{out}");
    }

    #[test]
    fn a_403_names_the_instance() {
        let mut m = sample();
        key(&mut m, KeyCode::Char('1'));
        key(&mut m, KeyCode::Char('4'));
        send(
            &mut m,
            ResponseBody::Error {
                request: RequestKey::Connections,
                error: crate::airflow::client::ClientError::Forbidden,
            },
        );
        assert!(
            draw(&m, 100, 20)
                .contains("You don't have permission to see connections on production."),
        );
    }

    #[test]
    fn the_title_shows_the_count() {
        let out = draw(&sample(), 100, 20);
        assert!(out.contains("┌ Connections · 3 "), "{out}");
    }
    #[test]
    fn no_text_is_dark_gray() {
        let b = crate::ui::testing::render_to_buffer(120, 30, |f| crate::ui::render(f, &sample()));
        crate::ui::testing::assert_no_dark_gray_text(&b, "connections");
    }
}
