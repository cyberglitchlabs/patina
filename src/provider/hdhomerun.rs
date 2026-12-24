//! SiliconDust's guide for HDHomeRun owners
//! (<https://info.hdhomerun.com/info/dvr:xmltv>): one XMLTV document for every
//! channel the tuner receives, a few days long without a subscription.
//!
//! Each download first reads the tuner's current `DeviceAuth` (it changes
//! about daily) from `discover.json`, then asks SiliconDust. `DeviceAuth` is a
//! credential: it is never logged or stored.

use jiff::Timestamp;
use std::collections::{HashMap, HashSet};
use std::io::Read;

use async_trait::async_trait;
use bytes::Bytes;
use flate2::read::GzDecoder;
use roxmltree::{Document, Node, ParsingOptions};
use serde::Deserialize;
use url::Url;

use super::gracenote::map_status;
use super::{
    Delivery, FetchError, MAX_BODY_BYTES, ParsedWindow, Provider, ProviderChannel, RawResponse,
    read_body_limited,
};
use crate::config::LineupCfg;
use crate::model::{Observation, ProviderId, canonical_id};

pub const DEFAULT_BASE_URL: &str = "https://api.hdhomerun.com/";
/// Starts every provider channel id of this provider, so feeds can tell its
/// channels from authoritative ones.
pub const CHANNEL_ID_PREFIX: &str = "hdhr:";
/// SiliconDust documents the API for third-party clients, so say who we are.
const USER_AGENT: &str = concat!("patina/", env!("CARGO_PKG_VERSION"));
const MAX_TITLE_CHARS: usize = 500;
const MAX_DESC_CHARS: usize = 4000;

pub struct HdHomeRunProvider {
    id: ProviderId,
    client: reqwest::Client,
    base_url: Url,
    device_url: Url,
}

#[derive(Deserialize)]
struct Discover {
    #[serde(rename = "DeviceAuth")]
    device_auth: Option<String>,
}

impl HdHomeRunProvider {
    pub fn new(id: ProviderId, client: reqwest::Client, base_url: Url, device_url: Url) -> Self {
        Self {
            id,
            client,
            base_url,
            device_url,
        }
    }

    async fn device_auth(&self) -> Result<String, FetchError> {
        let failed = |why: String| FetchError::Transient(format!("tuner discover.json: {why}"));
        let mut url = self.device_url.clone();
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        let url = url
            .join("discover.json")
            .map_err(|e| failed(e.to_string()))?;
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| failed(e.without_url().to_string()))?;
        let body = read_body_limited(resp, MAX_BODY_BYTES)
            .await
            .map_err(failed)?;
        serde_json::from_slice::<Discover>(&body)
            .map_err(|e| failed(e.to_string()))?
            .device_auth
            .filter(|a| !a.is_empty())
            .ok_or_else(|| failed("no DeviceAuth".to_string()))
    }
}

/// Undo the `Content-Encoding: gzip` the API requires clients to accept,
/// refusing a result larger than `MAX_BODY_BYTES`.
fn gunzip(body: &[u8]) -> Result<Bytes, FetchError> {
    let mut out = Vec::new();
    let limit = MAX_BODY_BYTES as u64;
    GzDecoder::new(body)
        .take(limit + 1)
        .read_to_end(&mut out)
        .map_err(|e| FetchError::Transient(format!("bad gzip body: {e}")))?;
    if out.len() as u64 > limit {
        return Err(FetchError::Transient(format!(
            "response body larger than {MAX_BODY_BYTES} bytes; refused"
        )));
    }
    Ok(Bytes::from(out))
}

#[async_trait]
impl Provider for HdHomeRunProvider {
    fn id(&self) -> &ProviderId {
        &self.id
    }

    fn delivery(&self) -> Delivery {
        Delivery::Snapshot
    }

    fn borrows_channel_ids(&self) -> bool {
        true
    }

    async fn fetch_window(
        &self,
        _lineup: &LineupCfg,
        _window_start: Timestamp,
    ) -> Result<RawResponse, FetchError> {
        let auth = self.device_auth().await?;
        let url = self
            .base_url
            .join("api/xmltv")
            .map_err(|e| FetchError::Fatal(format!("bad base url: {e}")))?;
        // `without_url` keeps the DeviceAuth query out of the logs.
        let resp = self
            .client
            .get(url)
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .header(reqwest::header::ACCEPT_ENCODING, "gzip")
            .query(&[("DeviceAuth", auth.as_str())])
            .send()
            .await
            .map_err(|e| FetchError::Transient(e.without_url().to_string()))?;

        let status = resp.status().as_u16();
        let header = |name| {
            resp.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let retry_after = header(reqwest::header::RETRY_AFTER);
        let gzipped = header(reqwest::header::CONTENT_ENCODING)
            .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));
        // 400 means "not this window" to the fetch layer; here there is only
        // the whole guide, so it is an ordinary failure.
        map_status(status, retry_after.as_deref()).map_err(|e| match e {
            FetchError::BadWindow => FetchError::Fatal(format!("HTTP {status}")),
            other => other,
        })?;
        let body = read_body_limited(resp, MAX_BODY_BYTES)
            .await
            .map_err(FetchError::Transient)?;
        let body = if gzipped { gunzip(&body)? } else { body };
        Ok(RawResponse { status, body })
    }

    fn parse(&self, _lineup: &LineupCfg, raw: &RawResponse, fetched_at: Timestamp) -> ParsedWindow {
        let fail = |why: String| {
            tracing::warn!(error = %why, "hdhomerun: unrecognised response");
            ParsedWindow {
                parse_error: Some(why),
                ..ParsedWindow::default()
            }
        };
        let Ok(text) = std::str::from_utf8(&raw.body) else {
            return fail("not UTF-8".to_string());
        };
        // XMLTV documents may name a DTD; it is never loaded.
        let options = ParsingOptions {
            allow_dtd: true,
            ..ParsingOptions::default()
        };
        let doc = match Document::parse_with_options(text, options) {
            Ok(d) => d,
            Err(e) => return fail(e.to_string()),
        };
        let root = doc.root_element();
        if !root.has_tag_name("tv") {
            return fail("not an XMLTV document".to_string());
        }

        let mut out = ParsedWindow::default();
        // XMLTV channel id -> the canonical channels it feeds (one station
        // can be received on several numbers).
        let mut stations: HashMap<&str, Vec<usize>> = HashMap::new();
        let mut numbers = HashSet::new();
        for node in root.children().filter(|n| n.has_tag_name("channel")) {
            let Some(xml_id) = node.attribute("id") else {
                continue;
            };
            let names: Vec<String> = node
                .children()
                .filter(|n| n.has_tag_name("display-name"))
                .filter_map(text_of)
                .collect();
            let Some(number) =
                child_text(node, "lcn").or_else(|| names.iter().find(|n| is_number(n)).cloned())
            else {
                continue;
            };
            if !numbers.insert(number.clone()) {
                continue;
            }
            stations.entry(xml_id).or_default().push(out.channels.len());
            out.channels.push(ProviderChannel {
                provider_channel_id: format!("{CHANNEL_ID_PREFIX}{number}"),
                call_sign: call_sign(&names, &number),
                number,
            });
        }
        // A name used on several numbers would be one id: tell them apart.
        let mut uses: HashMap<_, u32> = HashMap::new();
        for c in &out.channels {
            *uses.entry(canonical_id(&c.call_sign)).or_default() += 1;
        }
        for c in &mut out.channels {
            if uses[&canonical_id(&c.call_sign)] > 1 {
                c.call_sign = format!("{} {}", c.call_sign, c.number);
            }
        }

        let mut seen = HashSet::new();
        for node in root.children().filter(|n| n.has_tag_name("programme")) {
            let Some(channels) = node.attribute("channel").and_then(|id| stations.get(id)) else {
                continue;
            };
            let (Some(start), Some(end)) = (
                node.attribute("start").and_then(parse_time),
                node.attribute("stop").and_then(parse_time),
            ) else {
                out.dropped.invalid_time += 1;
                continue;
            };
            if end <= start {
                out.dropped.invalid_time += 1;
                continue;
            }
            let Some(title) = child_text(node, "title") else {
                out.dropped.missing_title += 1;
                continue;
            };
            let title = truncate(&title, MAX_TITLE_CHARS);
            let (season, episode) = season_episode(node);
            for &i in channels {
                let channel = canonical_id(&out.channels[i].call_sign);
                if !seen.insert((channel.clone(), start, end, title.clone())) {
                    out.dropped.duplicate += 1;
                    continue;
                }
                out.observations.push(Observation {
                    provider: self.id.clone(),
                    channel,
                    start,
                    end,
                    title: title.clone(),
                    subtitle: child_text(node, "sub-title"),
                    description: child_text(node, "desc").map(|d| truncate(&d, MAX_DESC_CHARS)),
                    image_url: child(node, "icon")
                        .and_then(|n| n.attribute("src"))
                        .filter(|u| crate::xmltv::is_http_url(u))
                        .map(str::to_owned),
                    season,
                    episode,
                    rating: child(node, "rating").and_then(|r| child_text(r, "value")),
                    genres: node
                        .children()
                        .filter(|n| n.has_tag_name("category"))
                        .filter_map(text_of)
                        .collect(),
                    fetched_at,
                });
            }
        }
        // Success would put the next download a day away, so an answer with
        // nothing in it is a failure, to be retried.
        if out.observations.is_empty() {
            return fail("no programmes in the document".to_string());
        }
        out
    }
}

fn child<'a, 'i>(node: Node<'a, 'i>, name: &str) -> Option<Node<'a, 'i>> {
    node.children().find(|n| n.has_tag_name(name))
}

/// The element's trimmed text, if it has any. SiliconDust has been seen to
/// backslash-escape quotes, which XML does not need.
fn text_of(node: Node<'_, '_>) -> Option<String> {
    let text = node.text()?.replace("\\'", "'").replace("\\\"", "\"");
    Some(text.trim().to_owned()).filter(|t| !t.is_empty())
}

fn child_text(node: Node<'_, '_>, name: &str) -> Option<String> {
    child(node, name).and_then(text_of)
}

/// A channel number such as `5` or `5.2`.
fn is_number(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_digit() || c == '.')
}

/// The first display-name that is a name rather than a number, without a
/// leading channel number.
fn call_sign(names: &[String], number: &str) -> String {
    names
        .iter()
        .filter(|n| !is_number(n))
        .map(|n| {
            n.strip_prefix(number)
                .and_then(|rest| rest.strip_prefix(' '))
                .unwrap_or(n)
                .trim()
                .to_owned()
        })
        .find(|n| !n.is_empty())
        .unwrap_or_else(|| format!("CH {number}"))
}

/// XMLTV time: `20260914220000 +0000` (seconds and offset optional, UTC
/// without one).
fn parse_time(s: &str) -> Option<Timestamp> {
    let (digits, offset) = match s.trim().split_once(' ') {
        Some((d, o)) => (d, o.trim()),
        None => (s.trim(), "+0000"),
    };
    let format = match digits.len() {
        14 => "%Y%m%d%H%M%S %z",
        12 => "%Y%m%d%H%M %z",
        _ => return None,
    };
    Timestamp::strptime(format, format!("{digits} {offset}")).ok()
}

/// From `<episode-num system="onscreen">S01E02</episode-num>`.
fn season_episode(node: Node<'_, '_>) -> (Option<u32>, Option<u32>) {
    node.children()
        .filter(|n| n.has_tag_name("episode-num") && n.attribute("system") == Some("onscreen"))
        .filter_map(text_of)
        .find_map(|t| {
            let (season, episode) = t
                .to_ascii_uppercase()
                .strip_prefix('S')?
                .split_once('E')
                .map(|(s, e)| (s.parse().ok(), e.parse().ok()))?;
            Some((season, episode))
        })
        .unwrap_or((None, None))
}

fn truncate(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}
