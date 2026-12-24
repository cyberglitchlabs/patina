//! Lining up a second provider's channels with the first one's.
//!
//! The master guide is keyed by canonical channel id, which comes from the
//! call sign. A tuner-based guide names stations the way the tuner does,
//! which need not be Gracenote's call sign, so without this step one station
//! would get two ids and the two guides would never be merged. Channel
//! numbers are what both agree on.

use std::collections::{HashMap, HashSet};

use crate::model::{ChannelId, canonical_id};
use crate::provider::{ParsedWindow, ProviderChannel};

/// Rename `parsed`'s channels after the `reference` channels (those of the
/// authoritative providers) and move its programmes along.
///
/// * One reference station has the channel's number: take its call sign.
/// * Several do: take the one whose call sign also matches, if any.
/// * Otherwise the channel keeps its own name, with the number appended if a
///   reference station elsewhere already uses that id, so that two different
///   stations are never merged.
pub fn align(parsed: &mut ParsedWindow, reference: &[ProviderChannel]) {
    let taken: HashSet<ChannelId> = reference
        .iter()
        .map(|r| canonical_id(&r.call_sign))
        .collect();
    let mut renamed: HashMap<ChannelId, ChannelId> = HashMap::new();
    for c in &mut parsed.channels {
        let old = canonical_id(&c.call_sign);
        let number = c.number.trim();
        let same_number: Vec<&ProviderChannel> = reference
            .iter()
            .filter(|r| r.number.trim() == number)
            .collect();
        let station: HashSet<ChannelId> = same_number
            .iter()
            .map(|r| canonical_id(&r.call_sign))
            .collect();
        let found = if station.len() == 1 {
            same_number.first()
        } else {
            same_number
                .iter()
                .find(|r| canonical_id(&r.call_sign) == old)
        };
        match found {
            Some(r) => c.call_sign = r.call_sign.clone(),
            None if taken.contains(&old) => c.call_sign = format!("{} {number}", c.call_sign),
            None => continue,
        }
        renamed.insert(old, canonical_id(&c.call_sign));
    }
    // Two numbers may now share one station: keep one copy of each programme.
    let mut seen = HashSet::new();
    parsed.observations.retain_mut(|o| {
        if let Some(new) = renamed.get(&o.channel) {
            o.channel = new.clone();
        }
        seen.insert((o.channel.clone(), o.start, o.end, o.title.clone()))
    });
}
