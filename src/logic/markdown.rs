//! Markdown docs (`doc_md`) as lines of marked text for the docs view. Colors
//! are the UI's business.

use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};

/// `cell` without the spaces at its ends.
fn trimmed(mut cell: Vec<Piece>) -> Vec<Piece> {
    if let Some(first) = cell.first_mut() {
        first.text = first.text.trim_start().to_string();
    }
    if let Some(last) = cell.last_mut() {
        last.text = last.text.trim_end().to_string();
    }
    cell.retain(|p| !p.text.is_empty());
    cell
}

/// How a piece of text is marked. More than one can be on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Mark {
    pub heading: bool,
    pub strong: bool,
    pub emphasis: bool,
    pub code: bool,
    pub link: bool,
    /// A link's address, drawn after its text.
    pub quiet: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    pub text: String,
    pub mark: Mark,
}

/// One line of the docs. `first` starts it, and `rest` starts each row it
/// wraps onto, so a list item's text hangs under its bullet.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DocLine {
    pub first: String,
    pub rest: String,
    pub pieces: Vec<Piece>,
}

impl DocLine {
    pub fn text(&self) -> String {
        self.pieces.iter().map(|p| p.text.as_str()).collect()
    }
}

/// `md` as lines, with one blank line between blocks and none at either end.
pub fn lines(md: &str) -> Vec<DocLine> {
    let mut b = Builder::default();
    for event in Parser::new_ext(md, Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS) {
        b.event(event);
    }
    b.finish()
}

/// The first line of `md` as plain text, for a one-line summary.
pub fn first_line(md: &str) -> Option<String> {
    lines(md)
        .iter()
        .map(|l| l.text().trim().to_string())
        .find(|t| !t.is_empty())
}

#[derive(Default)]
struct Builder {
    out: Vec<DocLine>,
    line: Option<DocLine>,
    mark: Mark,
    strong: usize,
    emphasis: usize,
    link: Option<String>,
    /// Each open list's next number, `None` for bullets.
    lists: Vec<Option<u64>>,
    /// What wrapped rows of the open list items start with.
    items: Vec<String>,
    quotes: usize,
    code: bool,
    table_row: Option<Vec<Vec<Piece>>>,
    /// The rows of the open table, each with whether it is the header.
    table: Vec<(Vec<Vec<Piece>>, bool)>,
}

impl Builder {
    fn quote(&self) -> String {
        "│ ".repeat(self.quotes)
    }

    fn flush(&mut self) {
        if let Some(line) = self.line.take() {
            self.out.push(line);
        }
    }

    fn gap(&mut self) {
        self.flush();
        if self
            .out
            .last()
            .is_some_and(|l| !l.pieces.is_empty() || !l.first.trim().is_empty())
        {
            self.out.push(DocLine::default());
        }
    }

    /// A new block: a gap before it unless it sits inside a list item.
    fn block(&mut self) {
        if self.items.is_empty() {
            self.gap();
        } else {
            self.flush();
        }
    }

    fn start(&mut self, first: String, rest: String) {
        self.flush();
        let quote = self.quote();
        self.line = Some(DocLine {
            first: format!("{quote}{first}"),
            rest: format!("{quote}{rest}"),
            pieces: Vec::new(),
        });
    }

    fn indent(&self) -> String {
        self.items.last().cloned().unwrap_or_default()
    }

    fn push(&mut self, text: &str, mark: Mark) {
        if text.is_empty() {
            return;
        }
        if let Some(cells) = &mut self.table_row {
            if let Some(cell) = cells.last_mut() {
                cell.push(Piece {
                    text: text.to_string(),
                    mark,
                });
            }
            return;
        }
        if self.line.is_none() {
            let indent = self.indent();
            self.start(indent.clone(), indent);
        }
        let line = self.line.as_mut().expect("started above");
        match line.pieces.last_mut() {
            Some(last) if last.mark == mark => last.text.push_str(text),
            _ => line.pieces.push(Piece {
                text: text.to_string(),
                mark,
            }),
        }
    }

    fn marked(&self) -> Mark {
        Mark {
            strong: self.strong > 0,
            emphasis: self.emphasis > 0,
            link: self.link.is_some(),
            ..self.mark
        }
    }

    fn event(&mut self, event: Event) {
        match event {
            Event::Start(tag) => self.open(tag),
            Event::End(tag) => self.close(tag),
            Event::Text(t) if self.code => {
                let indent = format!("{}  ", self.indent());
                for row in t.strip_suffix('\n').unwrap_or(&t).split('\n') {
                    self.start(indent.clone(), indent.clone());
                    let mark = Mark {
                        code: true,
                        ..Mark::default()
                    };
                    self.push(row, mark);
                    if row.is_empty() {
                        self.line
                            .as_mut()
                            .expect("started above")
                            .pieces
                            .push(Piece {
                                text: String::new(),
                                mark,
                            });
                    }
                }
                self.flush();
            }
            Event::Text(t) => self.push(&t, self.marked()),
            Event::Code(t) => {
                let mark = Mark {
                    code: true,
                    ..self.marked()
                };
                self.push(&t, mark);
            }
            Event::Html(t) | Event::InlineHtml(t) => self.push(t.trim_end(), self.marked()),
            Event::SoftBreak => self.push(" ", self.marked()),
            Event::HardBreak => {
                let rest = self
                    .line
                    .as_ref()
                    .map(|l| l.rest[self.quote().len()..].to_string())
                    .unwrap_or_default();
                self.start(rest.clone(), rest);
            }
            Event::Rule => {
                self.block();
                self.start(String::new(), String::new());
                self.push("────────", Mark::default());
                self.flush();
            }
            Event::TaskListMarker(done) => {
                self.push(if done { "[x] " } else { "[ ] " }, Mark::default())
            }
            _ => {}
        }
    }

    fn open(&mut self, tag: Tag) {
        match tag {
            Tag::Heading { .. } => {
                self.block();
                self.mark.heading = true;
            }
            Tag::Paragraph => {
                let fresh_item = self.line.as_ref().is_some_and(|l| l.pieces.is_empty());
                if !fresh_item {
                    self.block();
                }
            }
            Tag::BlockQuote(_) => {
                self.block();
                self.quotes += 1;
            }
            Tag::CodeBlock(_) => {
                self.block();
                self.code = true;
            }
            Tag::List(start) => {
                if self.lists.is_empty() {
                    self.gap();
                }
                self.lists.push(start);
            }
            Tag::Item => {
                let depth = self.lists.len().max(1);
                let indent = "  ".repeat(depth - 1);
                let marker = match self.lists.last_mut() {
                    Some(Some(n)) => {
                        let m = format!("{n}. ");
                        *n += 1;
                        m
                    }
                    _ if depth == 1 => "• ".to_string(),
                    _ => "◦ ".to_string(),
                };
                let rest = format!("{indent}{}", " ".repeat(marker.chars().count()));
                self.start(format!("{indent}{marker}"), rest.clone());
                self.items.push(rest);
            }
            Tag::Emphasis => self.emphasis += 1,
            Tag::Strong => self.strong += 1,
            Tag::Link { dest_url, .. } => self.link = Some(dest_url.to_string()),
            Tag::Table(_) => self.block(),
            Tag::TableHead | Tag::TableRow => self.table_row = Some(Vec::new()),
            Tag::TableCell => {
                if let Some(cells) = &mut self.table_row {
                    cells.push(Vec::new());
                }
            }
            _ => {}
        }
    }

    fn close(&mut self, tag: TagEnd) {
        match tag {
            TagEnd::Heading(_) => {
                self.flush();
                self.mark.heading = false;
            }
            TagEnd::Paragraph => self.flush(),
            TagEnd::BlockQuote(_) => {
                self.flush();
                self.quotes = self.quotes.saturating_sub(1);
            }
            TagEnd::CodeBlock => self.code = false,
            TagEnd::List(_) => {
                self.flush();
                self.lists.pop();
            }
            TagEnd::Item => {
                self.flush();
                self.items.pop();
            }
            TagEnd::Emphasis => self.emphasis = self.emphasis.saturating_sub(1),
            TagEnd::Strong => self.strong = self.strong.saturating_sub(1),
            TagEnd::Link => {
                if let Some(url) = self.link.take() {
                    let shown = self.line.as_ref().is_some_and(|l| l.text().ends_with(&url));
                    if !shown {
                        let mark = Mark {
                            quiet: true,
                            ..Mark::default()
                        };
                        self.push(&format!(" ({url})"), mark);
                    }
                }
            }
            TagEnd::TableHead | TagEnd::TableRow => {
                if let Some(cells) = self.table_row.take() {
                    let cells = cells.into_iter().map(trimmed).collect();
                    self.table.push((cells, tag == TagEnd::TableHead));
                }
            }
            TagEnd::Table => self.draw_table(),
            _ => {}
        }
    }

    /// The open table's rows, each cell padded to its column's widest.
    fn draw_table(&mut self) {
        let rows = std::mem::take(&mut self.table);
        let width = |cell: &[Piece]| cell.iter().map(|p| p.text.chars().count()).sum::<usize>();
        let mut widths: Vec<usize> = Vec::new();
        for (cells, _) in &rows {
            for (i, cell) in cells.iter().enumerate() {
                if widths.len() <= i {
                    widths.push(0);
                }
                widths[i] = widths[i].max(width(cell));
            }
        }
        for (cells, header) in rows {
            self.start(String::new(), String::new());
            let last = cells.len().saturating_sub(1);
            for (i, cell) in cells.into_iter().enumerate() {
                if i > 0 {
                    self.push(" │ ", Mark::default());
                }
                let pad = widths[i] - width(&cell);
                for piece in cell {
                    let mark = Mark {
                        strong: piece.mark.strong || header,
                        ..piece.mark
                    };
                    self.push(&piece.text, mark);
                }
                if i < last {
                    self.push(&" ".repeat(pad), Mark::default());
                }
            }
            self.flush();
        }
    }

    fn finish(mut self) -> Vec<DocLine> {
        self.flush();
        while self.out.last().is_some_and(|l| l.pieces.is_empty()) {
            self.out.pop();
        }
        self.out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(md: &str) -> Vec<String> {
        lines(md)
            .iter()
            .map(|l| format!("{}{}", l.first, l.text()))
            .collect()
    }

    fn piece<'a>(lines: &'a [DocLine], text: &str) -> &'a Piece {
        lines
            .iter()
            .flat_map(|l| &l.pieces)
            .find(|p| p.text == text)
            .unwrap_or_else(|| panic!("{text:?} not in {lines:?}"))
    }

    #[test]
    fn headings_and_paragraphs_are_blocks_with_one_blank_line_between() {
        let md = "# Load forecast\n\n\nScores forecasts\nagainst actual load.\n\n## Inputs\nGold data.\n";
        assert_eq!(
            texts(md),
            vec![
                "Load forecast",
                "",
                "Scores forecasts against actual load.",
                "",
                "Inputs",
                "",
                "Gold data.",
            ]
        );
        let l = lines(md);
        assert!(piece(&l, "Load forecast").mark.heading);
        assert!(!piece(&l, "Gold data.").mark.heading);
    }

    #[test]
    fn inline_marks_are_kept() {
        let l = lines("Use **bold**, *italic*, `code` and [the docs](https://x.io/d).");
        assert!(piece(&l, "bold").mark.strong);
        assert!(piece(&l, "italic").mark.emphasis);
        assert!(piece(&l, "code").mark.code);
        assert!(piece(&l, "the docs").mark.link);
        assert!(piece(&l, " (https://x.io/d)").mark.quiet);
        assert_eq!(
            texts("Use **bold** and [the docs](https://x.io/d)."),
            vec!["Use bold and the docs (https://x.io/d)."]
        );
    }

    #[test]
    fn lists_get_bullets_numbers_and_a_hanging_indent() {
        let md = "- one\n- two\n  - nested\n\n3. third\n4. fourth\n";
        assert_eq!(
            texts(md),
            vec!["• one", "• two", "  ◦ nested", "", "3. third", "4. fourth"]
        );
        let l = lines(md);
        assert_eq!(l[0].rest, "  ");
        assert_eq!(l[2].rest, "    ");
        assert_eq!(l[4].rest, "   ");
    }

    #[test]
    fn code_blocks_keep_their_lines_and_indent() {
        let md = "Run it:\n\n```bash\nspark-submit score.py \\\n  --date 2026-12-05\n```\n\nDone.";
        assert_eq!(
            texts(md),
            vec![
                "Run it:",
                "",
                "  spark-submit score.py \\",
                "    --date 2026-12-05",
                "",
                "Done.",
            ]
        );
        assert!(piece(&lines(md), "spark-submit score.py \\").mark.code);
    }

    #[test]
    fn quotes_rules_and_tables_read_as_text() {
        assert_eq!(texts("> Careful here."), vec!["│ Careful here."]);
        assert_eq!(texts("a\n\n---\n\nb"), vec!["a", "", "────────", "", "b"]);
        let table =
            "| Field | Value |\n|---|---|\n| Runs | 06:00 UTC |\n| Takes | about `10` s |\n";
        assert_eq!(
            texts(table),
            vec!["Field │ Value", "Runs  │ 06:00 UTC", "Takes │ about 10 s",]
        );
        let l = lines(table);
        assert!(piece(&l, "Field").mark.strong);
        assert!(!l[1].pieces[0].mark.strong);
        assert!(piece(&l, "10").mark.code);
    }

    #[test]
    fn the_first_line_is_plain_text() {
        assert_eq!(
            first_line("\n\n# Building **load** forecast\n\nMore."),
            Some("Building load forecast".into())
        );
        assert_eq!(first_line("- `a` item"), Some("a item".into()));
        assert_eq!(first_line("   \n"), None);
    }
}
