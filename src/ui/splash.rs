//! The splash art: a black sheet with the art centered on it, sliding down.

use std::sync::LazyLock;

use ratatui::{Frame, style::Color};

use crate::logic::ansi_art::{Art, KONA, parse};
use crate::logic::splash::drop_rows;
use crate::model::Model;

static ART: LazyLock<Art> = LazyLock::new(|| parse(KONA));

/// xterm 256-color index for each DOS color.
const XTERM: [u8; 16] = [
    16, 124, 34, 130, 19, 127, 37, 248, 240, 203, 83, 227, 63, 207, 87, 231,
];

/// DOS color `index` (0-15) as the nearest fixed color of the xterm 256-color palette.
/// The terminal theme does not change these, so the art keeps its colors.
pub fn color(index: u8) -> Color {
    Color::Indexed(XTERM[usize::from(index & 0x0F)])
}

/// Draws the splash over everything. Draws nothing when there is no splash.
pub fn render(f: &mut Frame, model: &Model) {
    if let Some(progress) = model.splash_progress() {
        draw(f, progress, &ART);
    }
}

/// Draws the black sheet with `art` centered on it, `progress` of the way down.
fn draw(f: &mut Frame, progress: f64, art: &Art) {
    let area = f.area();
    let drop = i32::from(drop_rows(progress, area.height));
    let (height, width) = (i32::from(area.height), i32::from(area.width));
    // Where the art's first row and column sit on the sheet. Negative when the art
    // is larger than the screen, which clips it equally on both sides.
    let top = (height - i32::from(art.height())) / 2;
    let left = (width - i32::from(art.width)) / 2;
    let buffer = f.buffer_mut();
    for y in drop..height {
        for x in 0..width {
            let cell = &mut buffer[(area.x + x as u16, area.y + y as u16)];
            cell.reset();
            cell.set_bg(color(0));
        }
    }
    for (r, row) in art.rows.iter().enumerate() {
        let y = drop + top + r as i32;
        if !(drop..height).contains(&y) {
            continue;
        }
        for (c, art_cell) in row.iter().enumerate() {
            let x = left + c as i32;
            if !(0..width).contains(&x) {
                continue;
            }
            buffer[(area.x + x as u16, area.y + y as u16)]
                .set_char(art_cell.ch)
                .set_fg(color(art_cell.fg))
                .set_bg(color(art_cell.bg));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::logic::ansi_art::parse_at;
    use crate::logic::splash::{HOLD, SCROLL};
    use crate::logic::zone::Tz;
    use crate::ui::testing::render_to_buffer;
    use jiff::SignedDuration;
    use ratatui::buffer::Buffer;

    const BLACK: Color = Color::Indexed(16);

    fn model(elapsed: Option<SignedDuration>) -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let mut m = Model::from_config(&Config::from_yaml(yaml, &|_| None).unwrap(), Tz::UTC);
        m.ui.splash = elapsed.map(|e| m.now - e);
        m
    }

    /// The whole app with the real splash on top.
    fn render_app(width: u16, height: u16, m: &Model) -> Buffer {
        render_to_buffer(width, height, |f| crate::ui::render::render(f, m))
    }

    /// Only the splash, with `art`, `progress` of the way through the slide.
    fn draw_art(width: u16, height: u16, progress: f64, art: &Art) -> Buffer {
        render_to_buffer(width, height, |f| draw(f, progress, art))
    }

    /// Two rows: bright red `AB`, then green ` C`.
    fn small_art() -> Art {
        parse_at(b"\x1b[1;31mAB\r\n\x1b[0;32m C", 80)
    }

    fn row_black(b: &Buffer, y: u16) -> bool {
        (0..b.area.width).all(|x| b[(x, y)].bg == BLACK)
    }

    #[test]
    fn color_maps_every_dos_color() {
        let want = [
            16, 124, 34, 130, 19, 127, 37, 248, 240, 203, 83, 227, 63, 207, 87, 231,
        ];
        for (index, xterm) in want.into_iter().enumerate() {
            assert_eq!(
                color(index as u8),
                Color::Indexed(xterm),
                "DOS color {index}"
            );
        }
    }

    #[test]
    fn holding_fills_the_screen_black_and_centers_the_art() {
        let b = draw_art(10, 6, 0.0, &small_art());
        assert!((0..6).all(|y| row_black(&b, y)));
        assert_eq!(b[(4, 2)].symbol(), "A");
        assert_eq!(b[(4, 2)].fg, color(9));
        assert_eq!(b[(5, 3)].symbol(), "C");
        assert_eq!(b[(5, 3)].fg, color(2));
        assert_eq!(b[(4, 1)].symbol(), " ");
    }

    #[test]
    fn the_art_slides_down_with_the_sheet() {
        let b = draw_art(10, 6, 0.5, &small_art());
        assert!((0..3).all(|y| !row_black(&b, y)));
        assert!((3..6).all(|y| row_black(&b, y)));
        assert_eq!(b[(4, 5)].symbol(), "A");
    }

    #[test]
    fn half_way_shows_the_app_on_top() {
        let b = render_app(100, 40, &model(Some(HOLD + SCROLL / 2)));
        assert!((0..20).all(|y| (0..100).all(|x| b[(x, y)].bg != BLACK)));
        assert!(row_black(&b, 20));
        assert_eq!(b[(0, 0)].symbol(), "┌");
    }

    #[test]
    fn no_splash_draws_nothing() {
        let b = render_app(100, 40, &model(None));
        assert!((0..40).all(|y| (0..100).all(|x| b[(x, y)].bg != BLACK)));
    }

    #[test]
    fn art_larger_than_the_screen_is_clipped_evenly() {
        let art = parse_at(b"ABCD\r\nEFGH\r\nIJKL\r\nMNOP", 80);
        let b = draw_art(2, 2, 0.0, &art);
        assert_eq!(b[(0, 0)].symbol(), "F");
        assert_eq!(b[(1, 0)].symbol(), "G");
        assert_eq!(b[(0, 1)].symbol(), "J");
        assert_eq!(b[(1, 1)].symbol(), "K");
    }

    #[test]
    fn a_tiny_terminal_does_not_panic() {
        for elapsed in [SignedDuration::ZERO, HOLD + SCROLL / 2] {
            let b = render_app(10, 4, &model(Some(elapsed)));
            assert!(row_black(&b, 3));
        }
    }
}
