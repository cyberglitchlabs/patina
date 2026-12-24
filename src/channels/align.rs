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
/// authoritative providers) and move its programmes along. The call sign
/// identifies a station better than the number does (guides disagree about
/// some numbers), so:
///
/// * A channel whose call sign is a reference station's stays as it is.
/// * Otherwise, if exactly one reference station has its number and no other
///   channel here is that station by name, it takes that station's call sign.
/// * Otherwise it keeps its own name.
pub fn align(parsed: &mut ParsedWindow, reference: &[ProviderChannel]) {
    let known: HashSet<ChannelId> = reference
        .iter()
        .map(|r| canonical_id(&r.call_sign))
        .collect();
    let named: HashSet<ChannelId> = parsed
        .channels
        .iter()
        .map(|c| canonical_id(&c.call_sign))
        .filter(|id| known.contains(id))
        .collect();
    let mut renamed: HashMap<ChannelId, ChannelId> = HashMap::new();
    for c in &mut parsed.channels {
        let old = canonical_id(&c.call_sign);
        if known.contains(&old) {
            continue;
        }
        let number = c.number.trim();
        let mut same_number = reference.iter().filter(|r| r.number.trim() == number);
        let Some(first) = same_number.next() else {
            continue;
        };
        let new = canonical_id(&first.call_sign);
        if named.contains(&new) || same_number.any(|r| canonical_id(&r.call_sign) != new) {
            continue;
        }
        c.call_sign = first.call_sign.clone();
        renamed.insert(old, new);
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
