//! The HDHomeRun (SiliconDust) provider: parsing, lining its channels up with
//! Gracenote's, and both providers running together through `patina::app`.
//! Everything is local and the stations are made up.

mod support;

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::Query;
use axum::http::{Request, StatusCode, header};
use axum::routing::get;
use flate2::Compression;
use flate2::write::GzEncoder;
use http_body_util::BodyExt;
use jiff::Timestamp;
use patina::app::{App, AppDeps, build};
use patina::channels::align::align;
use patina::clock::FakeClock;
use patina::config::{Config, LineupCfg};
use patina::model::{ChannelId, ProviderId};
use patina::provider::gracenote::http_client;
use patina::provider::hdhomerun::HdHomeRunProvider;
use patina::provider::{ParsedWindow, Provider, ProviderChannel, RawResponse};
use support::fake_provider::{Behavior, FakeProvider};
use tower::ServiceExt;
use url::Url;

fn at(s: &str) -> Timestamp {
    s.parse().unwrap()
}

fn now0() -> Timestamp {
    at("2026-10-31T20:00:00Z")
}

fn channel_xml(station: &str, number: &str, call_sign: &str) -> String {
    format!(
        "<channel id=\"{station}.hdhomerun.com\">\
         <display-name>{call_sign}</display-name>\
         <display-name>{number} {call_sign}</display-name>\
         <display-name>{number}</display-name>\
         <display-name>NET</display-name>\
         <lcn>{number}</lcn>\
         <icon src=\"https://img.hdhomerun.com/channels/{station}.png\"/>\
         </channel>"
    )
}

fn programme_xml(station: &str, start: &str, stop: &str, title: &str) -> String {
    format!(
        "<programme start=\"{start} +0000\" stop=\"{stop} +0000\" channel=\"{station}.hdhomerun.com\">\
         <title>{title}</title><sub-title>An episode</sub-title>\
         <desc lang=\"en\">About it.</desc><category>Series</category>\
         <category>Sitcom</category>\
         <icon src=\"https://img.hdhomerun.com/titles/C1.jpg\"/>\
         <episode-num system=\"dd_progid\">EP00000001.0001</episode-num>\
         <episode-num system=\"onscreen\">S06E22</episode-num>\
         <previously-shown/></programme>"
    )
}

fn document(body: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE tv SYSTEM \"xmltv.dtd\">\n<tv source-info-name=\"HDHomeRun\">{body}</tv>"
    )
}

fn parse(xml: &str) -> ParsedWindow {
    let url = Url::parse("http://127.0.0.1:1/").unwrap(); // never contacted
    let p = HdHomeRunProvider::new(
        ProviderId("hdhr".into()),
        http_client(Duration::from_secs(5)).unwrap(),
        url.clone(),
        url,
    );
    let lineup = LineupCfg {
        name: "tuner".into(),
        lineup_id: String::new(),
        postal_code: String::new(),
        country: String::new(),
    };
    let raw = RawResponse {
        status: 200,
        body: xml.to_owned().into(),
    };
    p.parse(&lineup, &raw, now0())
}

fn channel(number: &str, call_sign: &str) -> ProviderChannel {
    ProviderChannel {
        provider_channel_id: format!("id-{number}-{call_sign}"),
        number: number.into(),
        call_sign: call_sign.into(),
    }
}

fn names(w: &ParsedWindow) -> Vec<(&str, &str)> {
    w.channels
        .iter()
        .map(|c| (c.number.as_str(), c.call_sign.as_str()))
        .collect()
}

#[test]
fn parses_channels_and_programmes() {
    let w = parse(&document(&format!(
        "{}{}",
        channel_xml("US1", "11.1", "WAAADT"),
        programme_xml("US1", "20261031210000", "20261031213000", "It\\'s On"),
    )));
    assert_eq!(w.parse_error, None);
    assert_eq!(names(&w), [("11.1", "WAAADT")]);
    assert_eq!(w.channels[0].provider_channel_id, "hdhr:11.1");
    let o = &w.observations[0];
    assert_eq!(o.channel, ChannelId("WAAADT.us".into()));
    assert_eq!(o.start, at("2026-10-31T21:00:00Z"));
    assert_eq!(o.end, at("2026-10-31T21:30:00Z"));
    assert_eq!(o.title, "It's On");
    assert_eq!(o.subtitle.as_deref(), Some("An episode"));
    assert_eq!(o.description.as_deref(), Some("About it."));
    assert_eq!((o.season, o.episode), (Some(6), Some(22)));
    assert_eq!(o.genres, ["Series", "Sitcom"]);
    assert_eq!(
        o.image_url.as_deref(),
        Some("https://img.hdhomerun.com/titles/C1.jpg")
    );
}

#[test]
fn a_station_on_two_numbers_and_a_name_used_twice_stay_apart() {
    let w = parse(&document(&format!(
        "{}{}{}{}",
        channel_xml("US1", "5.1", "WBBB"),
        channel_xml("US1", "5.2", "WBBB"),
        channel_xml("US2", "7.1", "WCCC"),
        programme_xml("US1", "20261031210000", "20261031213000", "Twice"),
    )));
    assert_eq!(
        names(&w),
        [("5.1", "WBBB 5.1"), ("5.2", "WBBB 5.2"), ("7.1", "WCCC")]
    );
    assert_eq!(w.observations.len(), 2, "both numbers get the programme");
}

#[test]
fn bad_documents_are_parse_errors() {
    for body in ["not xml", "<html></html>", ""] {
        assert!(parse(body).parse_error.is_some(), "{body:?}");
    }
}

#[test]
fn channels_are_lined_up_by_call_sign_then_number() {
    let mut w = parse(&document(&format!(
        "{}{}{}{}{}{}",
        channel_xml("US1", "2.1", "OTHERNAME"),
        channel_xml("US2", "4.1", "WMOVED"),
        channel_xml("US3", "5.7", "WHAT"),
        channel_xml("US4", "6.1", "WSTALE"),
        channel_xml("US5", "99.2", "WOWN"),
        programme_xml("US1", "20261031210000", "20261031213000", "Show"),
    )));
    align(
        &mut w,
        &[
            channel("2.1", "WREF"),
            channel("4", "WMOVED"),
            channel("4.1", "WNOTIT"),
            channel("5.7", "WONE"),
            channel("5.7", "WTWO"),
            channel("6.1", "WMOVED"),
        ],
        &[],
    );
    assert_eq!(
        names(&w),
        [
            ("2.1", "WREF"),
            ("4.1", "WMOVED"), // the name beats the number
            ("5.7", "WHAT"),   // two candidates
            ("6.1", "WSTALE"), // that station is already here by name
            ("99.2", "WOWN"),
        ]
    );
    assert_eq!(w.observations[0].channel, ChannelId("WREF.us".into()));
}

#[test]
fn an_exclusive_number_takes_the_reference_station_whatever_its_name() {
    let mut w = parse(&document(&format!(
        "{}{}{}",
        channel_xml("US1", "11.4", "WSHOP"),
        channel_xml("US1", "33.4", "WSHOP"),
        programme_xml("US1", "20261031210000", "20261031213000", "Show"),
    )));
    // Two numbers, one station id, as when a name is shared after alignment.
    for c in &mut w.channels {
        c.call_sign = "WSHOP".into();
    }
    w.observations.truncate(1);
    w.observations[0].channel = ChannelId("WSHOP.us".into());
    align(
        &mut w,
        &[channel("11.4", "WQUEST"), channel("33.4", "WSHOP")],
        &["11.4".into()],
    );
    assert_eq!(names(&w), [("11.4", "WQUEST"), ("33.4", "WSHOP")]);
    let mut channels: Vec<&str> = w
        .observations
        .iter()
        .map(|o| o.channel.0.as_str())
        .collect();
    channels.sort_unstable();
    assert_eq!(
        channels,
        ["WQUEST.us", "WSHOP.us"],
        "both keep the programme"
    );
}

#[test]
fn a_document_without_programmes_is_a_parse_error() {
    for body in ["", &channel_xml("US1", "2.1", "WAAA")] {
        assert!(parse(&document(body)).parse_error.is_some(), "{body:?}");
    }
}

// ----------------------------------------------------------------- the stack

struct FakeHdHomeRun {
    url: String,
    downloads: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for FakeHdHomeRun {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// The tuner (`discover.json`, `lineup.json`) and SiliconDust's API, which
/// answers gzipped and only to the right `DeviceAuth`.
async fn fake_hdhomerun() -> FakeHdHomeRun {
    fake_hdhomerun_until("20261031220000").await
}

/// Its programme on 2.1 runs from 21:00 to `stop`.
async fn fake_hdhomerun_until(stop: &str) -> FakeHdHomeRun {
    let guide = document(&format!(
        "{}{}{}{}",
        channel_xml("US1", "2.1", "KTCAX"),
        channel_xml("US2", "99.1", "WONLY"),
        programme_xml("US1", "20261031210000", stop, "Tuner Show"),
        programme_xml("US2", "20261031210000", "20261031220000", "Only Here"),
    ));
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(guide.as_bytes()).unwrap();
    let body = gz.finish().unwrap();
    let downloads = Arc::new(AtomicUsize::new(0));
    let counter = downloads.clone();
    let app = Router::new()
        .route(
            "/discover.json",
            get(|| async { r#"{"DeviceAuth":"secret auth+1"}"# }),
        )
        .route(
            "/lineup.json",
            get(|| async {
                r#"[{"GuideNumber":"2.1","GuideName":"TPT"},{"GuideNumber":"99.1","GuideName":"ONLY"}]"#
            }),
        )
        .route(
            "/api/xmltv",
            get(move |Query(q): Query<std::collections::HashMap<String, String>>| {
                let (body, counter) = (body.clone(), counter.clone());
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    if q.get("DeviceAuth").map(String::as_str) != Some("secret auth+1") {
                        return (StatusCode::FORBIDDEN, [(header::CONTENT_ENCODING, "identity")], Vec::new());
                    }
                    (StatusCode::OK, [(header::CONTENT_ENCODING, "gzip")], body)
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    FakeHdHomeRun {
        url,
        downloads,
        server,
    }
}

async fn start(gracenote: &FakeProvider, tuner: &FakeHdHomeRun, clock: Arc<FakeClock>) -> App {
    start_with(gracenote, tuner, clock, "").await
}

/// `start`, with extra settings on the `hdhomerun` provider.
async fn start_with(
    gracenote: &FakeProvider,
    tuner: &FakeHdHomeRun,
    clock: Arc<FakeClock>,
    extra: &str,
) -> App {
    start_on("sqlite::memory:", gracenote, tuner, clock, extra).await
}

async fn start_on(
    database_url: &str,
    gracenote: &FakeProvider,
    tuner: &FakeHdHomeRun,
    clock: Arc<FakeClock>,
    extra: &str,
) -> App {
    // The tuner lineup is listed first on purpose: Gracenote's channels must
    // still win.
    let text = format!(
        r#"
database_url = "{database_url}"

[[providers]]
kind = "hdhomerun"
name = "hdhomerun"
base_url = "{url}"
device_url = "{url}"
{extra}
[[providers.lineups]]
name = "tuner"

[[providers]]
kind = "gracenote"
name = "gracenote"
base_url = "{gn}"
[[providers.lineups]]
name = "ota"
lineup_id = "USA-OTA55401"
postal_code = "55401"
country = "USA"

[[sources]]
kind = "hdhomerun"
url = "{url}"
lineups = ["tuner", "ota"]
"#,
        url = tuner.url,
        gn = gracenote.base_url(),
    );
    let config = Config::load(&Default::default(), Some(&text)).unwrap();
    let app = build(config, AppDeps::with_clock(clock)).await.unwrap();
    app.feeds.refresh_channels().await;
    app
}

async fn feed(app: &App) -> String {
    get_text(app, "/xmltv/all.xml").await
}

async fn get_text(app: &App, uri: &str) -> String {
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let resp = app.router.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(body.to_vec()).unwrap()
}

/// The providers with an observation on any slot of `channel`.
async fn observers(app: &App, channel: &str) -> Vec<String> {
    let slots = app
        .store
        .slots_with_observations(
            &ChannelId(channel.into()),
            at("2026-10-01T00:00:00Z"),
            at("2026-12-01T00:00:00Z"),
        )
        .await
        .unwrap();
    let mut out: Vec<String> = slots
        .iter()
        .flat_map(|s| &s.observations)
        .map(|o| o.observation.provider.0.clone())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The providers with an observation on a slot of the shared station that
/// has not aired by `now0`.
async fn unaired_observers(app: &App) -> Vec<String> {
    let slots = app
        .store
        .slots_with_observations(
            &ChannelId("KTCADT.us".into()),
            now0(),
            at("2026-12-01T00:00:00Z"),
        )
        .await
        .unwrap();
    let mut out: Vec<String> = slots
        .iter()
        .filter(|s| s.slot.end > now0())
        .flat_map(|s| &s.observations)
        .map(|o| o.observation.provider.0.clone())
        .collect();
    out.sort();
    out.dedup();
    out
}

#[tokio::test]
async fn both_providers_fill_one_guide() {
    let gracenote = FakeProvider::start().await;
    gracenote.set_default(Behavior::ok_shifted());
    let tuner = fake_hdhomerun().await;
    let clock = Arc::new(FakeClock::new(now0()));
    let app = start(&gracenote, &tuner, clock.clone()).await;

    // Gracenote is configured second, yet its channels are stored first.
    app.scheduler.tick().await;
    assert_eq!(tuner.downloads.load(Ordering::SeqCst), 1);
    clock.advance(Duration::from_secs(3600));
    app.scheduler.tick().await;
    app.janitor.run_once().await;
    app.scheduler.tick().await;
    assert_eq!(
        tuner.downloads.load(Ordering::SeqCst),
        1,
        "not due again, also after the janitor ran"
    );
    clock.advance(Duration::from_secs(28 * 3600));
    app.scheduler.tick().await;
    assert_eq!(tuner.downloads.load(Ordering::SeqCst), 2);

    assert_eq!(
        observers(&app, "KTCADT.us").await,
        ["gracenote", "hdhomerun"]
    );
    assert_eq!(observers(&app, "WONLY.us").await, ["hdhomerun"]);
    let xml = feed(&app).await;
    assert_eq!(xml.matches("<channel ").count(), 2, "{xml}");
    assert!(xml.contains("<channel id=\"KTCADT.us\""), "{xml}");
    assert!(xml.contains("<channel id=\"WONLY.us\""), "{xml}");
    assert!(!xml.contains("secret"), "DeviceAuth must not leak");
}

#[tokio::test]
async fn the_tuner_guide_serves_alone_while_gracenote_is_down() {
    let gracenote = FakeProvider::start().await;
    gracenote.set_default(Behavior::Status(503));
    let tuner = fake_hdhomerun().await;
    let app = start(&gracenote, &tuner, Arc::new(FakeClock::new(now0()))).await;
    app.scheduler.tick().await;
    let xml = feed(&app).await;
    assert!(xml.contains("Tuner Show"), "{xml}");
    assert!(xml.contains("Only Here"), "{xml}");
}

#[tokio::test]
async fn an_exclusive_channel_shows_only_the_tuner_guide() {
    let gracenote = FakeProvider::start().await;
    gracenote.set_default(Behavior::ok_shifted());
    let tuner = fake_hdhomerun().await;
    let clock = Arc::new(FakeClock::new(now0()));
    let app = start_with(
        &gracenote,
        &tuner,
        clock.clone(),
        r#"exclusive_channels = ["2.1"]"#,
    )
    .await;

    app.scheduler.tick().await;
    assert_eq!(unaired_observers(&app).await, ["hdhomerun"]);
    let xml = feed(&app).await;
    assert_eq!(xml.matches("<channel ").count(), 2, "{xml}");
    assert!(xml.contains("Tuner Show"), "{xml}");
    assert!(!xml.contains("Father Brown"), "{xml}");
    // Later Gracenote responses change nothing there.
    clock.advance(Duration::from_secs(12 * 3600));
    app.scheduler.tick().await;
    assert_eq!(unaired_observers(&app).await, ["hdhomerun"]);
}

/// `guide_check` of `/status`, and the metric.
async fn guide_check(app: &App) -> (serde_json::Value, String) {
    let status: serde_json::Value = serde_json::from_str(&get_text(app, "/status").await).unwrap();
    let metrics = get_text(app, "/metrics").await;
    let gauge = metrics
        .lines()
        .find_map(|l| l.strip_prefix("patina_guide_disagreeing_channels "))
        .unwrap()
        .to_owned();
    (status["guide_check"].clone(), gauge)
}

#[tokio::test]
async fn a_channel_the_guides_never_agree_on_is_reported() {
    let gracenote = FakeProvider::start().await;
    gracenote.set_default(Behavior::ok_shifted());
    let tuner = fake_hdhomerun_until("20261101210000").await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}/p.db?mode=rwc", dir.path().display());
    let clock = Arc::new(FakeClock::new(now0()));
    let app = start_on(&db, &gracenote, &tuner, clock.clone(), "").await;
    assert_eq!(
        guide_check(&app).await,
        (serde_json::Value::Null, "0".into())
    );

    app.scheduler.tick().await;
    let (check, gauge) = guide_check(&app).await;
    assert_eq!(check["channels_compared"], 1, "{check}");
    let channel = &check["channels"][0];
    assert_eq!(channel["number"], "2.1");
    assert_eq!(channel["id"], "KTCADT.us");
    assert_eq!(channel["agreement_pct"], 0.0);
    assert!(channel["exclusive_to"].is_null());
    let titles = &channel["examples"][0]["titles"];
    assert_eq!(titles["hdhomerun"], "Tuner Show");
    assert!(titles["gracenote"].is_string(), "{check}");
    assert_eq!(gauge, "1");
    drop(app);

    // After a restart it is there again without any request, and giving the
    // channel to one provider keeps it listed but no longer counts it.
    let requests = gracenote.request_count();
    let exclusive = r#"exclusive_channels = ["2.1"]"#;
    let app = start_on(&db, &gracenote, &tuner, clock, exclusive).await;
    app.scheduler.tick().await;
    let (check, gauge) = guide_check(&app).await;
    assert_eq!(check["channels"][0]["number"], "2.1", "{check}");
    assert_eq!(check["channels"][0]["exclusive_to"], "hdhomerun");
    assert_eq!(gauge, "0");
    assert_eq!(gracenote.request_count(), requests);
    assert_eq!(tuner.downloads.load(Ordering::SeqCst), 1);
}
