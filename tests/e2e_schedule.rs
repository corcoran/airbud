#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
/// For screens and keys.
const WAIT: Duration = Duration::from_secs(30);
/// For what the Schedule tab loads after it opens: runs, day counts, first
/// runs and time zones. Most of it waits behind every other call in the app's
/// background lane, so on a busy machine it takes minutes.
const LOADS: Duration = Duration::from_secs(180);

fn spawn(name: &str) -> (Tui, std::path::PathBuf) {
    spawn_wide(name, 140)
}

fn spawn_wide(name: &str, cols: u16) -> (Tui, std::path::PathBuf) {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        cols,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    (tui, cache)
}

#[test]
#[ignore]
fn the_schedule_has_a_today_week_row_and_tab_switches() {
    let (mut tui, cache) = spawn("sched-subrow");
    tui.wait_for_runs(WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("│ Today · Daily", WAIT).unwrap();
    assert_eq!(tui.inverse_at("Today ·"), Some(true));
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    assert_eq!(tui.inverse_at("Today ·"), Some(false), "{}", tui.screen());
    tui.send("BackTab").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    assert_eq!(tui.inverse_at("Today ·"), Some(true), "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn today_shows_now_line_and_failure() {
    let (mut tui, cache) = spawn("today");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.wait_for("15 min per cell", WAIT).unwrap();
    tui.wait_for("now ", WAIT).unwrap();
    tui.wait_for("reports_ingest", WAIT).unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("█ ran"), "{screen}");
    assert!(screen.contains("Tab daily"), "{screen}");
    // 140 columns show the whole day
    assert!(screen.contains("00:00 → 24:00"), "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}

/// The DAG name on the n-th row under the axis (0 is the highlighted one at the start).
fn row_name(tui: &Tui, n: usize) -> String {
    tui.screen()
        .lines()
        .nth(9 + n)
        .and_then(|l| l.trim_start_matches(['│', ' ']).split_whitespace().next())
        .unwrap_or("")
        .to_string()
}

#[test]
#[ignore]
fn enter_opens_exactly_the_highlighted_dag_and_esc_comes_back() {
    let (mut tui, cache) = spawn("today-enter");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    // Let the answers reorder the rows before picking one
    tui.wait_gone("time zone loading", LOADS).unwrap();
    std::thread::sleep(Duration::from_secs(2));
    tui.send("Down Down Down").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    let name = row_name(&tui, 3);
    assert!(!name.is_empty(), "{}", tui.screen());
    assert_eq!(tui.inverse_at(&name), Some(true), "{}", tui.screen());
    tui.send("Enter").unwrap();
    let no_run = format!("{name} has no run to open");
    let mut told = false;
    let opened = (0..100).any(|_| {
        let screen = tui.screen();
        told |= screen.contains(&no_run);
        let ok =
            screen.contains(&format!("Schedule ▸ {name}")) && !screen.contains("Schedule · Today");
        if !ok && !told {
            std::thread::sleep(Duration::from_millis(100));
        }
        ok || told
    });
    let opened = opened && !told;
    // A DAG with no run in the window says so instead
    assert!(opened || told, "{}", tui.screen());
    if opened {
        tui.send("Esc").unwrap();
        tui.wait_for("Schedule · Today", WAIT).unwrap();
    }
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn today_rows_keep_their_order_when_the_window_moves() {
    let (mut tui, cache) = spawn("today-order");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    tui.wait_for("weather_6h", WAIT).unwrap();
    let before = settled_names(&tui, 16);
    assert!(before.iter().all(|n| !n.is_empty()), "{}", tui.screen());
    tui.send("Right Right").unwrap();
    std::thread::sleep(Duration::from_millis(800));
    let after: Vec<String> = (0..16).map(|n| row_name(&tui, n)).collect();
    assert_eq!(after, before, "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

/// The DAG names on the first `rows` rows, once two reads half a second apart
/// agree and no zone is still loading. The order changes as zones arrive.
fn settled_names(tui: &Tui, rows: usize) -> Vec<String> {
    let names = |tui: &Tui| -> Vec<String> { (0..rows).map(|n| row_name(tui, n)).collect() };
    let deadline = std::time::Instant::now() + LOADS;
    let mut before = names(tui);
    loop {
        std::thread::sleep(Duration::from_millis(500));
        let now = names(tui);
        if now == before && !tui.screen().contains('~') {
            return now;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "not settled:\n{}",
            tui.screen()
        );
        before = now;
    }
}

#[test]
#[ignore]
fn today_and_week_list_the_dags_in_one_order() {
    let (mut tui, cache) = spawn("today-week-order");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    tui.wait_for("weather_6h", WAIT).unwrap();
    let today = settled_names(&tui, 18);
    assert!(today.iter().all(|n| !n.is_empty()), "{}", tui.screen());
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    assert_eq!(settled_names(&tui, 18), today, "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn arrow_keys_move_the_window_by_an_hour() {
    let (mut tui, cache) = spawn("today-hours");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("00:00 →", WAIT).unwrap();
    tui.send("Right").unwrap();
    tui.wait_for("01:00 →", WAIT).unwrap();
    tui.send("t").unwrap();
    tui.wait_for("00:00 →", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_for("failing now", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn week_shows_planted_cases() {
    let (mut tui, cache) = spawn("week");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    // The seeded gap: three hours of weather_hourly are missing on one day
    tui.wait_for("21 ○3", LOADS).unwrap();
    // reports_ingest failed on several days; its zone has to load first
    tui.wait_for("06:00 ✗", LOADS).unwrap();
    let screen = tui.screen();
    for line in ["weather_hourly", "reports_ingest"] {
        assert!(screen.contains(line), "{screen}");
    }
    assert!(screen.contains("✓ ran on time"), "{screen}");
    assert!(screen.contains("Tab timeline"), "{screen}");
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn week_expects_nothing_before_a_dags_first_run() {
    let (mut tui, cache) = spawn("week-first-run");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    // retry_demo is newer than the seeded history, so until a week after its
    // first run its row has days from before it existed
    let row = |tui: &Tui| -> String {
        let screen = tui.screen();
        let line = screen.lines().find(|l| l.contains("retry_demo"));
        line.unwrap_or("").to_string()
    };
    let deadline = std::time::Instant::now() + LOADS;
    while {
        let r = row(&tui);
        r.is_empty() || r.contains('…') || r.contains("0 ○")
    } {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(200));
    }
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn week_expects_a_dag_zoned_by_its_start_date_at_its_real_time() {
    use chrono::TimeZone;
    let (mut tui, cache) = spawn("week-zone");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    // pacific_prices fires at 13:30 in Los Angeles, and Airflow reports its zone as UTC
    let now = chrono::Utc::now();
    let fire = chrono_tz::America::Los_Angeles
        .from_local_datetime(&now.date_naive().and_hms_opt(13, 30, 0).unwrap())
        .single()
        .unwrap()
        .with_timezone(&chrono::Utc);
    let fire_text = fire.format("%H:%M").to_string();
    let row = |tui: &Tui| -> String {
        let screen = tui.screen();
        let line = screen.lines().find(|l| l.contains("pacific_prices"));
        line.unwrap_or("").to_string()
    };
    let deadline = std::time::Instant::now() + LOADS;
    while {
        let r = row(&tui);
        r.is_empty()
            || r.contains('~')
            || r.contains("missed")
            || (now < fire && !r.contains(&fire_text))
    } {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(200));
    }
    let r = row(&tui);
    assert!(!r.contains('?'), "{r}");
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn a_burst_of_down_keys_on_week_lands_on_the_right_row() {
    let (mut tui, cache) = spawn("week-burst");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    let names = settled_names(&tui, 8);
    for _ in 0..5 {
        tui.send("Down").unwrap();
    }
    let deadline = std::time::Instant::now() + WAIT;
    while tui.inverse_at(&names[5]) != Some(true) {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(tui.inverse_at(&names[4]), Some(false), "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn daily_fills_a_wide_screen_with_more_days() {
    let (mut tui, cache) = spawn_wide("daily-wide", 340);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    // 340 columns hold 26 days, ending today in the demo's UTC
    let label = |d: chrono::NaiveDate| d.format("%a %-d").to_string();
    // A day label stands alone: `Fri 1` must not match inside `Fri 15`
    let shows = |screen: &str, label: &str| {
        screen.match_indices(label).any(|(i, _)| {
            !screen[i + label.len()..]
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit())
        })
    };
    let first = chrono::Utc::now().date_naive();
    // Midnight can pass while the test runs, so either date may be today
    let fits = |screen: &str, today: chrono::NaiveDate| {
        shows(screen, &label(today))
            && shows(screen, &label(today - chrono::Duration::days(25)))
            && !shows(screen, &label(today - chrono::Duration::days(26)))
    };
    tui.wait_until_text(WAIT, |screen| {
        fits(screen, first) || fits(screen, chrono::Utc::now().date_naive())
    })
    .unwrap();
    let screen = tui.screen();
    assert!(screen.contains("│ Today · Daily"), "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn today_at_80_by_24_keeps_off_the_right_border() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-today-80-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        80,
        24,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.wait_for("reports_ingest", WAIT).unwrap();
    tui.wait_gone("loading…", LOADS).unwrap();
    let screen = tui.screen();
    let lines: Vec<&str> = screen.lines().collect();
    let top = lines
        .iter()
        .position(|l| l.starts_with("┌ Schedule"))
        .unwrap();
    let bottom = lines.iter().position(|l| l.starts_with("┌ Keys")).unwrap() - 1;
    for line in &lines[top + 1..bottom] {
        let chars: Vec<char> = line.chars().collect();
        assert_eq!(chars.len(), 80, "{screen}");
        assert_eq!(chars[78], ' ', "touches the border:\n{screen}");
    }
    let labels = lines[top + 4];
    let labels = labels.trim_matches(['│', ' ']);
    assert!(labels.contains("00:00"), "{screen}");
    for label in labels.split_whitespace() {
        assert!(
            label.len() == 5 && label.as_bytes()[2] == b':',
            "{label:?}\n{screen}"
        );
    }
    let legend = lines[bottom - 1];
    assert!(legend.contains("█ ran") && legend.contains('…'), "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}
