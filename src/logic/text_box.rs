//! A text box that holds one or several lines and a cursor.
//!
//! The cursor column counts chars, not bytes. `lines` is never empty.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextBox {
    lines: Vec<String>,
    row: usize,
    col: usize,
    multi_line: bool,
}

impl Default for TextBox {
    fn default() -> TextBox {
        TextBox::one_line("")
    }
}

fn byte_at(line: &str, col: usize) -> usize {
    line.char_indices().nth(col).map_or(line.len(), |(i, _)| i)
}

fn char_len(line: &str) -> usize {
    line.chars().count()
}

/// A one-line box loaded with `old` shows its line breaks as spaces, so that
/// text counts as unchanged too.
pub fn one_line_changed(old: &str, new: &str) -> bool {
    new != old && new != TextBox::one_line(old).text()
}

impl TextBox {
    pub fn one_line(text: &str) -> TextBox {
        TextBox::build(text, false)
    }

    pub fn multi_line(text: &str) -> TextBox {
        TextBox::build(text, true)
    }

    fn build(text: &str, multi_line: bool) -> TextBox {
        let mut b = TextBox {
            lines: vec![String::new()],
            row: 0,
            col: 0,
            multi_line,
        };
        b.set_text(text);
        b
    }

    pub fn text(&self) -> String {
        self.lines.join("\n")
    }

    /// Puts the cursor at the end. A one-line box turns line breaks into spaces.
    pub fn set_text(&mut self, text: &str) {
        self.lines = if self.multi_line {
            text.split('\n').map(str::to_string).collect()
        } else {
            vec![text.replace('\n', " ")]
        };
        self.row = self.lines.len() - 1;
        self.col = char_len(&self.lines[self.row]);
    }

    pub fn lines(&self) -> &[String] {
        &self.lines
    }

    pub fn cursor(&self) -> (usize, usize) {
        (self.row, self.col)
    }

    pub fn is_multi_line(&self) -> bool {
        self.multi_line
    }

    pub fn insert(&mut self, c: char) {
        let at = byte_at(&self.lines[self.row], self.col);
        self.lines[self.row].insert(at, c);
        self.col += 1;
    }

    /// Returns false and changes nothing in a one-line box.
    pub fn newline(&mut self) -> bool {
        if !self.multi_line {
            return false;
        }
        let at = byte_at(&self.lines[self.row], self.col);
        let rest = self.lines[self.row].split_off(at);
        self.row += 1;
        self.lines.insert(self.row, rest);
        self.col = 0;
        true
    }

    /// `\r\n` and `\r` count as one line break. A one-line box turns each
    /// break into a space. Other control characters are dropped.
    pub fn paste(&mut self, text: &str) {
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        for c in text.chars() {
            match c {
                '\n' if self.multi_line => {
                    self.newline();
                }
                '\n' => self.insert(' '),
                c if c.is_control() => {}
                c => self.insert(c),
            }
        }
    }

    pub fn backspace(&mut self) {
        if self.col > 0 {
            let at = byte_at(&self.lines[self.row], self.col - 1);
            self.lines[self.row].remove(at);
            self.col -= 1;
        } else if self.row > 0 {
            let line = self.lines.remove(self.row);
            self.row -= 1;
            self.col = char_len(&self.lines[self.row]);
            self.lines[self.row].push_str(&line);
        }
    }

    pub fn delete(&mut self) {
        if self.col < char_len(&self.lines[self.row]) {
            let at = byte_at(&self.lines[self.row], self.col);
            self.lines[self.row].remove(at);
        } else if self.row + 1 < self.lines.len() {
            let next = self.lines.remove(self.row + 1);
            self.lines[self.row].push_str(&next);
        }
    }

    pub fn clear(&mut self) {
        self.lines = vec![String::new()];
        self.row = 0;
        self.col = 0;
    }

    pub fn left(&mut self) {
        if self.col > 0 {
            self.col -= 1;
        } else if self.row > 0 {
            self.row -= 1;
            self.col = char_len(&self.lines[self.row]);
        }
    }

    pub fn right(&mut self) {
        if self.col < char_len(&self.lines[self.row]) {
            self.col += 1;
        } else if self.row + 1 < self.lines.len() {
            self.row += 1;
            self.col = 0;
        }
    }

    pub fn up(&mut self) {
        if self.row > 0 {
            self.row -= 1;
            self.col = self.col.min(char_len(&self.lines[self.row]));
        }
    }

    pub fn down(&mut self) {
        if self.row + 1 < self.lines.len() {
            self.row += 1;
            self.col = self.col.min(char_len(&self.lines[self.row]));
        }
    }

    pub fn home(&mut self) {
        self.col = 0;
    }

    pub fn end(&mut self) {
        self.col = char_len(&self.lines[self.row]);
    }

    /// Puts the cursor at the start of the first line.
    pub fn top(&mut self) {
        self.row = 0;
        self.col = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn type_str(b: &mut TextBox, s: &str) {
        for c in s.chars() {
            b.insert(c);
        }
    }

    #[test]
    fn typing_and_newline_build_lines() {
        let mut b = TextBox::multi_line("");
        type_str(&mut b, "ab");
        assert!(b.newline());
        b.insert('c');
        assert_eq!(b.text(), "ab\nc");
        assert_eq!(b.cursor(), (1, 1));
    }

    #[test]
    fn a_one_line_box_refuses_newline() {
        let mut b = TextBox::one_line("ab");
        assert!(!b.newline());
        assert_eq!(b.text(), "ab");
    }

    #[test]
    fn backspace_joins_lines() {
        let mut b = TextBox::multi_line("ab\nc");
        b.left();
        b.backspace();
        assert_eq!(b.text(), "abc");
        assert_eq!(b.cursor(), (0, 2));
    }

    #[test]
    fn delete_at_line_end_joins_the_next_line() {
        let mut b = TextBox::multi_line("ab\nc");
        b.up();
        b.end();
        b.delete();
        assert_eq!(b.text(), "abc");
        assert_eq!(b.cursor(), (0, 2));
    }

    #[test]
    fn moves_wrap_between_lines() {
        let mut b = TextBox::multi_line("ab\nc");
        b.left();
        assert_eq!(b.cursor(), (1, 0));
        b.left();
        assert_eq!(b.cursor(), (0, 2));
        b.right();
        assert_eq!(b.cursor(), (1, 0));
    }

    #[test]
    fn up_and_down_keep_the_column_within_the_line() {
        let mut b = TextBox::multi_line("abcdef\nab\nabcdef");
        b.up();
        b.up();
        b.home();
        for _ in 0..5 {
            b.right();
        }
        assert_eq!(b.cursor(), (0, 5));
        b.down();
        assert_eq!(b.cursor(), (1, 2));
        b.down();
        assert_eq!(b.cursor(), (2, 2));
    }

    #[test]
    fn paste_keeps_line_breaks_and_drops_carriage_returns() {
        let mut b = TextBox::multi_line("");
        b.paste("x\r\ny\rz");
        assert_eq!(b.text(), "x\ny\nz");
    }

    #[test]
    fn paste_into_one_line_turns_breaks_into_spaces() {
        let mut b = TextBox::one_line("");
        b.paste("a\nb\tc");
        assert_eq!(b.text(), "a bc");
    }

    #[test]
    fn multi_byte_characters_move_by_char() {
        let mut b = TextBox::one_line("é€");
        b.left();
        b.insert('x');
        assert_eq!(b.text(), "éx€");
    }

    #[test]
    fn clear_empties_and_keeps_one_line() {
        let mut b = TextBox::multi_line("a\nb");
        b.clear();
        assert_eq!(b.lines().len(), 1);
        assert_eq!(b.text(), "");
        assert_eq!(b.cursor(), (0, 0));
    }

    #[test]
    fn the_default_box_is_an_empty_one_line_box() {
        let mut b = TextBox::default();
        assert_eq!(b, TextBox::one_line(""));
        b.insert('x');
        assert_eq!(b.text(), "x");
    }
}
