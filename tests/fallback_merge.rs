//! A fallback provider (HDHomeRun) fills gaps and details next to the
//! authoritative one. The cases are the four overlapping pairs seen when both
//! first ran together, with made-up stations.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use jiff::Timestamp;
use patina::config::Weights;
use patina::ingest::WindowIngest;
use patina::model::{ChannelId, Observation, ProviderId};
use patina::provider::{ParsedWindow, ProviderChannel};
use patina::store::{Store, connect};

/// `hh:mm` on 2026-12-25; hours past 23 run into the next day.
fn at(t: &str) -> Timestamp {
    let (h, m) = t.split_once(':').unwrap();
    let base: Timestamp = "2026-12-25T00:00:00Z".parse().unwrap();
    base + jiff::SignedDuration::from_mins(
        h.parse::<i64>().unwrap() * 60 + m.parse::<i64>().unwrap(),
    )
}

/// Give `provider`'s programmes (start, end, title) for one station to the
/// master guide.
async fn ingest(
    store: &Arc<dyn Store>,
    provider: &str,
    fetched: &str,
    list: &[(&str, &str, &str)],
) {
    ingest_owned(store, None, provider, fetched, list).await;
}

/// `ingest`, with the station belonging to `owner` alone.
async fn ingest_owned(
    store: &Arc<dyn Store>,
    owner: Option<&str>,
    provider: &str,
    fetched: &str,
    list: &[(&str, &str, &str)],
) {
    let provider = ProviderId(provider.into());
    let mut w = ParsedWindow::default();
    w.channels.push(ProviderChannel {
        provider_channel_id: format!("{}-1", provider.0),
        number: "2.1".into(),
        call_sign: "WTST".into(),
    });
    w.observations = list
        .iter()
        .map(|&(start, end, title)| Observation {
            provider: provider.clone(),
            channel: ChannelId("WTST.us".into()),
            start: at(start),
            end: at(end),
            title: title.into(),
            subtitle: None,
            description: Some(format!("{} says {title}", provider.0)),
            image_url: None,
            season: None,
            episode: None,
            rating: None,
            genres: if provider.0 == "tuner" {
                vec!["Series".into()]
            } else {
                Vec::new()
            },
            fetched_at: at(fetched),
        })
        .collect();
    let mut ingest = WindowIngest::begin(store.clone(), &Weights::default(), None)
        .await
        .with_fallbacks(HashSet::from([ProviderId("tuner".into())]));
    ingest.set_owners(HashMap::from_iter(
        owner.map(|o| (ChannelId("WTST.us".into()), ProviderId(o.into()))),
    ));
    let done = ingest
        .window(&provider, "l", at("0:00")..at("48:00"), &w, at(fetched))
        .await;
    assert!(done.stored);
    ingest.finish().await;
}

async fn guide(store: &Arc<dyn Store>) -> Vec<(Timestamp, Timestamp, String)> {
    store
        .slots(ChannelId("WTST.us".into()), at("0:00"), at("48:00"))
        .await
        .unwrap()
        .into_iter()
        .map(|s| (s.start, s.end, s.title))
        .collect()
}

fn rows(list: &[(&str, &str, &str)]) -> Vec<(Timestamp, Timestamp, String)> {
    list.iter()
        .map(|&(s, e, t)| (at(s), at(e), t.to_string()))
        .collect()
}

async fn memory() -> Arc<dyn Store> {
    connect("sqlite::memory:").await.unwrap()
}

#[tokio::test]
async fn the_fallback_never_retimes_or_retitles_and_only_fills_gaps() {
    let store = memory().await;
    let main = [
        ("6:00", "7:45", "Chesterton"),
        ("20:00", "24:00", "Tower Cam"),
        ("24:00", "28:00", "Tower Cam Late"),
    ];
    let tuner = [
        ("5:35", "6:05", "Twilight"),   // overlaps the next one a little
        ("7:05", "8:05", "Mannix"),     // another show on a taken time
        ("10:00", "11:00", "Gap Show"), // a real gap
        ("19:00", "23:00", "Camera"),
        ("23:00", "27:00", "Camera"),
    ];
    ingest(&store, "main", "1:00", &main).await;
    ingest(&store, "tuner", "2:00", &tuner).await;
    let want = rows(&[
        ("6:00", "7:45", "Chesterton"),
        ("10:00", "11:00", "Gap Show"),
        ("20:00", "24:00", "Tower Cam"),
        ("24:00", "28:00", "Tower Cam Late"),
    ]);
    assert_eq!(guide(&store).await, want);
    // A newer tuner fetch still changes nothing that is the main provider's.
    ingest(&store, "tuner", "3:00", &tuner).await;
    assert_eq!(guide(&store).await, want);
}

#[tokio::test]
async fn the_main_provider_displaces_fallback_programmes() {
    let store = memory().await;
    ingest(
        &store,
        "tuner",
        "1:00",
        &[("5:00", "8:00", "Bath"), ("8:00", "9:00", "News")],
    )
    .await;
    ingest(&store, "main", "2:00", &[("7:00", "11:00", "Infomercials")]).await;
    assert_eq!(
        guide(&store).await,
        rows(&[("7:00", "11:00", "Infomercials")])
    );
}

#[tokio::test]
async fn details_are_only_taken_from_a_programme_with_the_same_title() {
    let store = memory().await;
    ingest(
        &store,
        "main",
        "1:00",
        &[
            ("6:00", "7:00", "Daily Mass"),
            ("7:00", "8:00", "The News!"),
        ],
    )
    .await;
    ingest(
        &store,
        "tuner",
        "2:00",
        &[("6:00", "7:00", "Gunsmoke"), ("7:00", "8:00", "the news")],
    )
    .await;
    let slots = store
        .slots(ChannelId("WTST.us".into()), at("0:00"), at("48:00"))
        .await
        .unwrap();
    assert!(slots[0].genres.is_empty(), "{:?}", slots[0]);
    assert_eq!(slots[1].genres, ["Series"]);
    assert_eq!(slots[1].title, "The News!");
}

#[tokio::test]
async fn an_owned_station_drops_and_ignores_the_others() {
    let store = memory().await;
    ingest(
        &store,
        "main",
        "1:00",
        &[
            ("6:00", "7:00", "Wrong"),
            ("7:00", "8:00", "Also Wrong"),
            ("30:00", "31:00", "Far Ahead"),
        ],
    )
    .await;
    let right = [("6:00", "6:30", "Right"), ("6:30", "7:30", "Also Right")];
    ingest_owned(&store, Some("tuner"), "tuner", "2:00", &right).await;
    assert_eq!(guide(&store).await, rows(&right));
    ingest_owned(
        &store,
        Some("tuner"),
        "main",
        "3:00",
        &[("9:00", "10:00", "Wrong Again")],
    )
    .await;
    assert_eq!(guide(&store).await, rows(&right));
}

#[tokio::test]
async fn an_owner_takes_over_a_shared_slot() {
    let store = memory().await;
    ingest(&store, "main", "1:00", &[("6:00", "7:00", "Wrong")]).await;
    let right = [("6:00", "7:00", "Right")];
    ingest(&store, "tuner", "2:00", &right).await;
    assert_eq!(guide(&store).await, rows(&[("6:00", "7:00", "Wrong")]));
    ingest_owned(&store, Some("tuner"), "tuner", "3:00", &right).await;
    assert_eq!(guide(&store).await, rows(&right));
}

/// A programme list without overlaps: (gap, length) pairs in half hours.
fn schedule() -> impl proptest::strategy::Strategy<Value = Vec<(u8, u8)>> {
    proptest::collection::vec((0..3u8, 1..6u8), 1..7)
}

fn lay_out(list: &[(u8, u8)], shift_mins: i64) -> Vec<(String, String, String)> {
    let mut t = 6 * 60 + shift_mins;
    let clock = |m: i64| format!("{}:{:02}", m / 60, m % 60);
    list.iter()
        .enumerate()
        .map(|(i, &(gap, len))| {
            let start = t + i64::from(gap) * 30;
            t = start + i64::from(len) * 30;
            (clock(start), clock(t), format!("Show {i}"))
        })
        .collect()
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(300))]

    /// Whatever order the two providers answer in, and however their times
    /// drift, a programme only the fallback lists never overlaps another.
    #[test]
    fn fallback_only_programmes_never_overlap(
        answers in proptest::collection::vec(
            (proptest::bool::ANY, schedule(), 0..4i64),
            1..6,
        ),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let store = memory().await;
            for (n, (is_main, list, shift)) in answers.iter().enumerate() {
                let provider = if *is_main { "main" } else { "tuner" };
                let owned = lay_out(list, shift * 5);
                let list: Vec<(&str, &str, &str)> = owned
                    .iter()
                    .map(|(s, e, t)| (s.as_str(), e.as_str(), t.as_str()))
                    .collect();
                ingest(&store, provider, &format!("1:{n:02}"), &list).await;
                // The same answer again changes nothing.
                let before = guide(&store).await;
                ingest(&store, provider, &format!("1:{n:02}"), &list).await;
                assert_eq!(guide(&store).await, before, "not stable");
                let slots = store
                    .slots_with_observations(&ChannelId("WTST.us".into()), at("0:00"), at("48:00"))
                    .await
                    .unwrap();
                for a in &slots {
                    if a.observations.iter().any(|o| o.observation.provider.0 != "tuner") {
                        continue;
                    }
                    for b in &slots {
                        assert!(
                            a.slot.id == b.slot.id
                                || a.slot.end <= b.slot.start
                                || b.slot.end <= a.slot.start,
                            "{:?} overlaps {:?}",
                            a.slot,
                            b.slot
                        );
                    }
                }
            }
        });
    }
}
