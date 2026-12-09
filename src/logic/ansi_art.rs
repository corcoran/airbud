//! DOS ANSI art (CP437 text with escape codes) as a grid of cells with DOS colors.

/// One character of the art. `fg` and `bg` are DOS color numbers 0-15.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtCell {
    pub ch: char,
    pub fg: u8,
    pub bg: u8,
}

/// The art, trimmed to its non-blank cells. Every row is `width` cells long.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Art {
    pub width: u16,
    pub rows: Vec<Vec<ArtCell>>,
}

impl Art {
    pub fn height(&self) -> u16 {
        u16::try_from(self.rows.len()).unwrap_or(u16::MAX)
    }
}

/// The splash art.
pub const KONA: &[u8] = include_bytes!("../../assets/kona.ans");

/// Width of art with no SAUCE width.
const DEFAULT_WIDTH: u16 = 80;

const EMPTY: ArtCell = ArtCell {
    ch: ' ',
    fg: 7,
    bg: 0,
};

/// DOS glyphs for CP437 bytes 0x00-0x1F, which art uses as picture characters.
const CONTROL_GLYPHS: [char; 32] = [
    ' ', '☺', '☻', '♥', '♦', '♣', '♠', '•', '◘', '○', '◙', '♂', '♀', '♪', '♫', '☼', '►', '◄', '↕',
    '‼', '¶', '§', '▬', '↨', '↑', '↓', '→', '←', '∟', '↔', '▲', '▼',
];

/// The character DOS showed for a decoded byte. Tab, LF, CR, ESC and the EOF byte
/// before a SAUCE record (0x1A) keep their control meaning.
fn screen_char(ch: char) -> char {
    match ch {
        '\t' | '\n' | '\r' | '\x1a' | '\x1b' => ch,
        '\x7f' => '⌂',
        c if (c as u32) < 0x20 => CONTROL_GLYPHS[c as usize],
        c => c,
    }
}

/// The character width in the file's SAUCE record, if it has one. The record is
/// the last 128 bytes. Only character art (DataType 1, FileType 0-2) with a width
/// from 1 to 1000 has one.
pub fn sauce_width(bytes: &[u8]) -> Option<u16> {
    let rec = &bytes[bytes.len().checked_sub(128)?..];
    if !rec.starts_with(b"SAUCE00") || rec[94] != 1 || rec[95] > 2 {
        return None;
    }
    let width = u16::from_le_bytes([rec[96], rec[97]]);
    (1..=1000).contains(&width).then_some(width)
}

/// The art drawn at its SAUCE width, or 80 columns without one.
pub fn parse(bytes: &[u8]) -> Art {
    parse_at(bytes, sauce_width(bytes).unwrap_or(DEFAULT_WIDTH))
}

/// SGR state. Colors are DOS numbers; `None` is the default.
#[derive(Clone, Copy, Default)]
struct Sgr {
    fg: Option<u8>,
    bg: Option<u8>,
    bold: bool,
}

impl Sgr {
    fn apply(&mut self, code: usize) {
        match code {
            0 => *self = Sgr::default(),
            1 => self.bold = true,
            22 => self.bold = false,
            30..=37 => self.fg = Some((code - 30) as u8),
            39 => self.fg = None,
            40..=47 => self.bg = Some((code - 40) as u8),
            49 => self.bg = None,
            90..=97 => self.fg = Some((code - 90 + 8) as u8),
            100..=107 => self.bg = Some((code - 100 + 8) as u8),
            _ => {}
        }
    }

    /// Bold means high intensity, as on DOS: it brightens colors 0-7.
    fn cell(&self, ch: char) -> ArtCell {
        let fg = self.fg.unwrap_or(EMPTY.fg);
        ArtCell {
            ch,
            fg: if self.bold && fg < 8 { fg + 8 } else { fg },
            bg: self.bg.unwrap_or(EMPTY.bg),
        }
    }
}

/// A grid of rows `width` columns wide, with a cursor, like the DOS screen the art
/// was made on.
struct Grid {
    width: usize,
    rows: Vec<Vec<ArtCell>>,
    row: usize,
    col: usize,
    /// Writing the last column wraps at once. A newline right after the wrap ends
    /// the same line, so it adds no blank row.
    just_wrapped: bool,
}

impl Grid {
    fn row_mut(&mut self, row: usize) -> &mut Vec<ArtCell> {
        if self.rows.len() <= row {
            self.rows.resize(row + 1, vec![EMPTY; self.width]);
        }
        &mut self.rows[row]
    }

    fn put(&mut self, cell: ArtCell) {
        let (row, col) = (self.row, self.col);
        self.row_mut(row)[col] = cell;
        self.col += 1;
        self.just_wrapped = self.col == self.width;
        if self.just_wrapped {
            self.row += 1;
            self.col = 0;
        }
    }

    fn newline(&mut self) {
        if !self.just_wrapped {
            self.row += 1;
        }
        self.col = 0;
        self.just_wrapped = false;
    }

    fn csi(&mut self, command: char, numbers: &[usize]) {
        let count = numbers[0].max(1);
        let last = self.width - 1;
        match command {
            'A' => self.row = self.row.saturating_sub(count),
            'B' => self.row += count,
            'C' => self.col = (self.col + count).min(last),
            'D' => self.col = self.col.saturating_sub(count),
            'H' | 'f' => {
                self.row = numbers[0].max(1) - 1;
                self.col = (numbers.get(1).copied().unwrap_or(1).max(1) - 1).min(last);
            }
            'K' => {
                let (row, col, width) = (self.row, self.col, self.width);
                let range = match numbers[0] {
                    1 => 0..col + 1,
                    2 => 0..width,
                    _ => col..width,
                };
                self.row_mut(row)[range].fill(EMPTY);
            }
            _ => return,
        }
        if matches!(command, 'A' | 'B' | 'H' | 'f') {
            self.just_wrapped = false;
        }
    }
}

/// The art drawn on a grid `width` columns wide, then trimmed to its non-blank cells.
pub fn parse_at(bytes: &[u8], width: u16) -> Art {
    use codepage_437::{BorrowFromCp437, CP437_CONTROL};

    let body = bytes.split(|b| *b == 0x1a).next().unwrap_or_default();
    let text: String = String::borrow_from_cp437(body, &CP437_CONTROL)
        .chars()
        .map(screen_char)
        .collect();
    let text = text.replace("\r\n", "\n").replace('\r', "\n");

    let mut grid = Grid {
        width: usize::from(width.max(1)),
        rows: Vec::new(),
        row: 0,
        col: 0,
        just_wrapped: false,
    };
    let mut sgr = Sgr::default();
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\x1b' if chars.peek() == Some(&'[') => {
                chars.next();
                let mut params = String::new();
                while let Some(&c) = chars.peek().filter(|c| ('\x30'..='\x3f').contains(*c)) {
                    params.push(c);
                    chars.next();
                }
                let mut intermediate = false;
                while chars.peek().is_some_and(|c| ('\x20'..='\x2f').contains(c)) {
                    intermediate = true;
                    chars.next();
                }
                let Some(command) = chars.next() else { break };
                if intermediate || params.starts_with(['?', '<', '=', '>']) {
                    continue;
                }
                let numbers: Vec<usize> = params
                    .split(';')
                    .map(|p| p.trim().parse().unwrap_or(0))
                    .collect();
                if command == 'm' {
                    numbers.iter().for_each(|code| sgr.apply(*code));
                } else {
                    grid.csi(command, &numbers);
                }
            }
            '\x1b' => {
                if chars
                    .next()
                    .is_some_and(|c| matches!(c, '(' | ')' | '*' | '+'))
                {
                    chars.next();
                }
            }
            '\t' => {
                grid.col = ((grid.col / 8 + 1) * 8).min(grid.width - 1);
                grid.just_wrapped = false;
            }
            '\n' => grid.newline(),
            _ => grid.put(sgr.cell(ch)),
        }
    }
    trim(grid.rows)
}

/// The smallest rectangle that holds every non-blank cell. A blank cell is a space
/// on the default background.
fn trim(rows: Vec<Vec<ArtCell>>) -> Art {
    let filled = |c: &ArtCell| c.ch != ' ' || c.bg != EMPTY.bg;
    let used: Vec<usize> = (0..rows.len())
        .filter(|r| rows[*r].iter().any(filled))
        .collect();
    let (Some(&top), Some(&bottom)) = (used.first(), used.last()) else {
        return Art {
            width: 0,
            rows: vec![],
        };
    };
    let rows = &rows[top..=bottom];
    let left = rows
        .iter()
        .filter_map(|row| row.iter().position(filled))
        .min()
        .unwrap_or(0);
    let right = rows
        .iter()
        .filter_map(|row| row.iter().rposition(filled))
        .max()
        .unwrap_or(0);
    Art {
        width: u16::try_from(right + 1 - left).unwrap_or(u16::MAX),
        rows: rows.iter().map(|row| row[left..=right].to_vec()).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(art: &Art) -> Vec<String> {
        art.rows
            .iter()
            .map(|row| row.iter().map(|c| c.ch).collect())
            .collect()
    }

    fn cell(bytes: &[u8]) -> ArtCell {
        parse_at(bytes, 80).rows[0][0]
    }

    #[test]
    fn plain_text_is_one_row() {
        let art = parse_at(b"AB", 80);
        assert_eq!(text(&art), ["AB"]);
        assert_eq!(art.width, 2);
    }

    #[test]
    fn bold_brightens_the_color() {
        assert_eq!(cell(b"\x1b[1;30mX").fg, 8);
        assert_eq!(cell(b"\x1b[0;35mX").fg, 5);
        assert_eq!(cell(b"\x1b[1mX").fg, 15);
        assert_eq!(cell(b"\x1b[1;37mX").fg, 15);
    }

    #[test]
    fn reset_restores_the_defaults() {
        let art = parse_at(b"\x1b[1;31;44mA\x1b[0mB", 80);
        assert_eq!(
            art.rows[0][1],
            ArtCell {
                ch: 'B',
                fg: 7,
                bg: 0
            }
        );
    }

    #[test]
    fn background_codes_set_bg() {
        assert_eq!(cell(b"\x1b[44mX").bg, 4);
        assert_eq!(cell(b"\x1b[104mX").bg, 12);
    }

    #[test]
    fn cp437_bytes_decode() {
        assert_eq!(text(&parse_at(&[0xDB, 0xBF, 0x03, 0x7F], 80)), ["█┐♥⌂"]);
    }

    #[test]
    fn crlf_cr_and_lf_each_end_a_row() {
        assert_eq!(text(&parse_at(b"A\r\nB\rC\nD", 80)), ["A", "B", "C", "D"]);
    }

    #[test]
    fn writing_the_last_column_wraps() {
        assert_eq!(text(&parse_at(b"ABCDE", 4)), ["ABCD", "E   "]);
        assert_eq!(text(&parse_at(b"ABCD\r\nE", 4)), ["ABCD", "E   "]);
    }

    #[test]
    fn cursor_forward_moves_right() {
        assert_eq!(text(&parse_at(b"A\x1b[3CB", 80)), ["A   B"]);
    }

    #[test]
    fn blank_border_is_trimmed() {
        let art = parse_at(b"\r\n\r\n   AB\r\n    C\r\n\r\n", 80);
        assert_eq!(text(&art), ["AB", " C"]);
        assert_eq!(art.width, 2);
    }

    #[test]
    fn a_coloured_space_is_not_trimmed() {
        let art = parse_at(b"\x1b[41m A", 80);
        assert_eq!(art.width, 2);
        assert_eq!(art.rows[0][0].bg, 1);
    }

    fn with_sauce(body: &[u8], width: u16) -> Vec<u8> {
        let mut rec = [b' '; 128];
        rec[..7].copy_from_slice(b"SAUCE00");
        rec[94] = 1;
        rec[95] = 1;
        rec[96..98].copy_from_slice(&width.to_le_bytes());
        let mut bytes = body.to_vec();
        bytes.push(0x1a);
        bytes.extend_from_slice(&rec);
        bytes
    }

    #[test]
    fn sauce_is_stripped_and_its_width_read() {
        let bytes = with_sauce(b"AB", 40);
        assert_eq!(sauce_width(&bytes), Some(40));
        assert_eq!(text(&parse(&bytes)), ["AB"]);
    }

    #[test]
    fn no_sauce_means_no_width() {
        assert_eq!(sauce_width(b"AB"), None);
    }

    #[test]
    fn empty_input_is_empty_art() {
        let art = parse_at(b"", 80);
        assert_eq!(art.width, 0);
        assert!(art.rows.is_empty());
    }

    #[test]
    fn kona_parses() {
        let art = parse(KONA);
        assert_eq!(art.height(), 28);
        assert!(art.width <= 80);
        let blank = |row: &Vec<ArtCell>| row.iter().all(|c| c.ch == ' ' && c.bg == 0);
        assert!(!blank(&art.rows[0]));
        assert!(!blank(art.rows.last().unwrap()));
        assert!(art.rows.iter().flatten().any(|c| c.fg == 8));
    }
}
