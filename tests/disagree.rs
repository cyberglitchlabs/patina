//! Comparing two guides channel by channel (`patina::disagree`).

use jiff::{SignedDuration, Timestamp};
use patina::disagree::compare;
use patina::model::{Observation, ProviderId, canonical_id};
use patina::provider::{ParsedWindow, ProviderChannel};

fn t0() -> Timestamp {
    "2026-11-01T00:00:00Z".parse().unwrap()
}

fn hour(h: i64) -> Timestamp {
    t0() + SignedDuration::from_hours(h)
}

fn show(provider: &str, station: &str, from: i64, until: i64, title: &str) -> Observation {
    Observation {
        provider: ProviderId(provider.into()),
        channel: canonical_id(station),
        start: hour(from),
        end: hour(until),
        title: title.into(),
        subtitle: None,
        description: None,
        image_url: None,
        season: None,
        episode: None,
        rating: None,
        genres: vec![],
        fetched_at: t0(),
    }
}

/// `hours` one-hour programmes from midnight, titled by `title`.
fn hourly(
    provider: &str,
    station: &str,
    hours: i64,
    title: impl Fn(i64) -> String,
) -> Vec<Observation> {
    (0..hours)
        .map(|h| show(provider, station, h, h + 1, &title(h)))
        .collect()
}

fn guide(channels: &[(&str, &str)], observations: Vec<Observation>) -> ParsedWindow {
    ParsedWindow {
        channels: channels
            .iter()
            .map(|(number, call_sign)| ProviderChannel {
                provider_channel_id: format!("hdhr:{number}"),
                number: (*number).into(),
                call_sign: (*call_sign).into(),
            })
            .collect(),
        observations,
        ..ParsedWindow::default()
    }
}

#[test]
fn only_channels_that_never_agree_are_reported() {
    let mut ours = hourly("hdhr", "WBAD", 24, |h| format!("Police {h}"));
    ours.extend(hourly("hdhr", "WALSO", 24, |h| format!("Western {h}")));
    ours.extend(hourly("hdhr", "WGOOD", 24, |h| format!("Show {h}")));
    // Right except for a quarter of the day: a schedule change, not another
    // station's listings.
    ours.extend(hourly("hdhr", "WHALF", 24, |h| match h {
        0..6 => "Late Change".into(),
        _ => format!("Show {h}"),
    }));
    let mut theirs = hourly("gn", "WBAD", 24, |h| format!("Shopping {h}"));
    theirs.extend(hourly("gn", "WALSO", 24, |h| format!("Mass {h}")));
    // Case and punctuation are not a disagreement.
    theirs.extend(hourly("gn", "WGOOD", 24, |h| format!("SHOW: {h}")));
    theirs.extend(hourly("gn", "WHALF", 24, |h| format!("Show {h}")));
    let ours = guide(
        &[
            ("11.4", "WALSO"),
            ("5.1", "WBAD"),
            ("5.2", "WGOOD"),
            ("5.3", "WHALF"),
        ],
        ours,
    );

    let (compared, found) = compare(&ours, &theirs, hour(10));
    assert_eq!(compared, 4);
    let numbers: Vec<&str> = found.iter().map(|d| d.number.as_str()).collect();
    assert_eq!(numbers, ["5.1", "11.4"], "in channel order");
    let bad = &found[0];
    assert_eq!((bad.compared_hours, bad.agreement_pct), (24.0, 0.0));
    let next: Vec<_> = bad
        .examples
        .iter()
        .map(|e| (e.from, e.titles["hdhr"].as_str(), e.titles["gn"].as_str()))
        .collect();
    assert_eq!(
        next,
        [
            (hour(10), "Police 10", "Shopping 10"),
            (hour(11), "Police 11", "Shopping 11"),
            (hour(12), "Police 12", "Shopping 12"),
        ],
        "what is on now and next, not what has aired"
    );
}

#[test]
fn a_few_hours_are_not_enough_to_judge() {
    let ours = guide(
        &[("5.1", "WBAD")],
        hourly("hdhr", "WBAD", 11, |_| "A".into()),
    );
    let short = hourly("gn", "WBAD", 24, |_| "B".into());
    assert_eq!(compare(&ours, &short, t0()), (0, vec![]));

    // The same programme sent in two windows counts once.
    let ours = guide(
        &[("5.1", "WBAD")],
        hourly("hdhr", "WBAD", 8, |_| "A".into()),
    );
    let mut twice = hourly("gn", "WBAD", 8, |_| "B".into());
    twice.extend(twice.clone());
    assert_eq!(compare(&ours, &twice, t0()), (0, vec![]));
}

#[test]
fn a_channel_only_one_guide_lists_is_not_compared() {
    let ours = guide(
        &[("5.1", "WONLY")],
        hourly("hdhr", "WONLY", 24, |_| "A".into()),
    );
    let theirs = hourly("gn", "WOTHER", 24, |_| "B".into());
    assert_eq!(compare(&ours, &theirs, t0()), (0, vec![]));
}
