//! A time zone as a small value that is cheap to copy and works in a map key.

use std::fmt;
use std::str::FromStr;
use std::sync::{LazyLock, OnceLock};

use jiff::civil::{Date, DateTime};
use jiff::tz::{AmbiguousOffset, TimeZone, TimeZoneDatabase};
use jiff::{Timestamp, ZonedDateTime};

/// An IANA time zone: its place in `ZONES`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Tz(u16);

/// The text is not the exact name of a zone.
#[derive(Debug, PartialEq, Eq)]
pub struct UnknownZone;

struct Zone {
    name: String,
    /// Read on first use, since reading every zone takes a while.
    rules: OnceLock<TimeZone>,
}

/// Files that some computers keep next to the zones. They are not places.
const NOT_PLACES: [&str; 3] = ["Factory", "localtime", "posixrules"];

/// UTC, then every other zone in name order: the computer's own and the ones
/// built into airbud, since some computers have no old names.
static ZONES: LazyLock<Vec<Zone>> = LazyLock::new(|| {
    let mut names: Vec<String> = jiff::tz::db()
        .available()
        .chain(TimeZoneDatabase::bundled().available())
        .map(|name| name.as_str().to_string())
        .filter(|name| name != "UTC" && !NOT_PLACES.contains(&name.as_str()))
        .collect();
    names.sort_unstable();
    names.dedup();
    std::iter::once("UTC".to_string())
        .chain(names)
        .map(|name| Zone {
            name,
            rules: OnceLock::new(),
        })
        .collect()
});

/// The rules of the zone called `name`: the computer's, which its updates keep
/// current, or the built-in ones when it has none.
fn rules(name: &str, computer: &TimeZoneDatabase) -> TimeZone {
    computer
        .get(name)
        .or_else(|_| TimeZoneDatabase::bundled().get(name))
        .unwrap_or(TimeZone::UTC)
}

impl Tz {
    pub const UTC: Tz = Tz(0);

    /// UTC, then every other zone in name order.
    pub fn all() -> impl Iterator<Item = Tz> {
        (0..ZONES.len()).map(|i| Tz(i as u16))
    }

    /// The IANA name, like `Europe/Berlin`.
    pub fn name(self) -> &'static str {
        &ZONES[usize::from(self.0)].name
    }

    fn rules(self) -> &'static TimeZone {
        let zone = &ZONES[usize::from(self.0)];
        zone.rules.get_or_init(|| rules(&zone.name, jiff::tz::db()))
    }

    /// `time` on this zone's clock.
    pub fn at(self, time: Timestamp) -> ZonedDateTime {
        time.to_zoned_datetime(self.rules().clone())
    }

    /// The date `time` falls on in this zone.
    pub fn day(self, time: Timestamp) -> Date {
        self.rules().to_datetime(time).date()
    }

    /// Seconds this zone's clock is ahead of UTC at `time`.
    pub fn offset(self, time: Timestamp) -> i32 {
        self.rules().to_offset(time).seconds()
    }

    /// The first time this zone's clock reads `local`. `None` when the clock skips it.
    pub fn earliest(self, local: DateTime) -> Option<Timestamp> {
        let found = self.rules().to_ambiguous_timestamp(local);
        match found.offset() {
            AmbiguousOffset::Gap { .. } => None,
            _ => found.earlier().ok(),
        }
    }
}

impl FromStr for Tz {
    type Err = UnknownZone;

    fn from_str(name: &str) -> Result<Tz, UnknownZone> {
        if name == "UTC" {
            return Ok(Tz::UTC);
        }
        ZONES[1..]
            .binary_search_by(|zone| zone.name.as_str().cmp(name))
            .map(|i| Tz(i as u16 + 1))
            .map_err(|_| UnknownZone)
    }
}

impl fmt::Debug for Tz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The zone called `name`.
#[cfg(any(test, feature = "e2e"))]
pub fn named(name: &str) -> Tz {
    name.parse().unwrap_or_else(|_| panic!("no zone {name}"))
}

/// The date `y`-`mo`-`d`.
#[cfg(any(test, feature = "e2e"))]
pub fn date(y: i32, mo: u32, d: u32) -> Date {
    Date::new(y as i16, mo as i8, d as i8).unwrap()
}

/// `y`-`mo`-`d` `h`:`mi`:`s` in UTC.
#[cfg(any(test, feature = "e2e"))]
pub fn instant(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> Timestamp {
    let local = date(y, mo, d).at(h as i8, mi as i8, s as i8, 0);
    TimeZone::UTC.to_timestamp(local).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_zone_reads_only_its_exact_name() {
        assert_eq!(
            "Europe/Berlin".parse::<Tz>().unwrap().name(),
            "Europe/Berlin"
        );
        for name in [
            "europe/berlin",
            "Europe/Berlin ",
            "Berlin",
            "",
            "Factory",
            "posixrules",
        ] {
            assert_eq!(name.parse::<Tz>(), Err(UnknownZone), "{name:?}");
        }
    }

    #[test]
    fn utc_is_the_zone_named_utc() {
        assert_eq!("UTC".parse(), Ok(Tz::UTC));
        assert_eq!(Tz::UTC.name(), "UTC");
        assert_ne!("Etc/UTC".parse(), Ok(Tz::UTC));
    }

    #[test]
    fn every_zone_reads_back_from_its_name_and_they_are_in_name_order() {
        let regions: Vec<Tz> = Tz::all().filter(|tz| tz.name().contains('/')).collect();
        assert!(regions.len() > 400, "{}", regions.len());
        assert!(regions.windows(2).all(|w| w[0].name() < w[1].name()));
        assert!(regions.iter().all(|tz| tz.name().parse() == Ok(*tz)));
    }

    #[test]
    fn a_zone_knows_its_clock_day_and_offset() {
        let berlin = named("Europe/Berlin");
        let time = instant(2026, 11, 28, 23, 30, 0);
        assert_eq!(berlin.at(time).strftime("%H:%M").to_string(), "00:30");
        assert_eq!(berlin.day(time), date(2026, 11, 29));
        assert_eq!(berlin.offset(time), 3600);
    }

    #[test]
    fn a_skipped_time_has_no_instant_and_a_repeated_one_has_its_first() {
        let toronto = named("America/Toronto");
        let local = |mo, d, h| date(2026, mo, d).at(h, 30, 0, 0);
        assert_eq!(toronto.earliest(local(3, 8, 2)), None);
        assert_eq!(
            toronto.earliest(local(11, 1, 1)),
            Some(instant(2026, 11, 1, 5, 30, 0))
        );
    }

    #[test]
    fn a_zone_uses_the_computers_rules_and_else_the_built_in_ones() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("Europe")).unwrap();
        std::fs::write(dir.path().join("Europe/Berlin"), fixed_est()).unwrap();
        let computer = TimeZoneDatabase::from_dir(dir.path()).unwrap();
        let hours = |name| {
            let time = instant(2026, 11, 28, 12, 0, 0);
            rules(name, &computer).to_offset(time).seconds() / 3600
        };
        assert_eq!(hours("Europe/Berlin"), -5);
        assert_eq!(hours("Asia/Tokyo"), 9);
    }

    /// A zone file with one clock, 5 hours behind UTC all year.
    fn fixed_est() -> Vec<u8> {
        let mut block = b"TZif2".to_vec();
        block.extend([0; 31]);
        block.extend([0, 0, 0, 1, 0, 0, 0, 4]);
        block.extend((-18_000_i32).to_be_bytes());
        block.extend(*b"\0\0EST\0");
        [&block[..], &block[..], b"\nEST5\n"].concat()
    }
}
