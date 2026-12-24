//! Finding channels where two guides never agree: a sign that one of them
//! lists another station's programmes.
//!
//! It compares what the providers SENT (the stored raw responses), not the
//! master guide. The master guide holds only what survived the merge: a
//! fallback's listing is dropped where another provider has one, and a
//! channel owned by one provider keeps nothing from the others.
//!
//! It only reports. Which of the two guides is right cannot be told from the
//! listings (ADR 0005), so nothing here changes the guide.

use jiff::{SignedDuration, Timestamp};
use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;

use crate::model::{ChannelId, Observation, ProviderId};
use crate::provider::ParsedWindow;
use crate::score::normalize_title;
use crate::store::channel_number_key;

/// Responses older than this are not compared.
pub const MAX_AGE: std::time::Duration = std::time::Duration::from_secs(48 * 3600);
/// Both guides must list a channel for at least this long to judge it: one
/// special event or marathon titled differently proves nothing.
const MIN_COMPARED: SignedDuration = SignedDuration::from_hours(12);
/// Guides "never agree" when they show the same title less than this share
/// of the time. Not zero, because two unrelated stations can both run
/// something called "Paid Programming" for a while.
const MAX_AGREEMENT: f64 = 0.1;
/// How many upcoming programmes are shown per channel.
const EXAMPLES: usize = 3;
/// Shorter overlaps (one guide running a few minutes over) make bad examples.
const MIN_EXAMPLE: SignedDuration = SignedDuration::from_mins(10);

/// The latest comparison of the guides, as shown in `/status`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GuideCheck {
    pub checked_at: Timestamp,
    /// Channels both guides list for long enough to compare.
    pub channels_compared: usize,
    /// Those that never agree, by channel number.
    pub channels: Vec<Disagreement>,
}

impl GuideCheck {
    /// Channels nobody has dealt with yet: not given to one provider.
    pub fn open(&self) -> impl Iterator<Item = &Disagreement> {
        self.channels.iter().filter(|c| c.exclusive_to.is_none())
    }
}

/// One channel on which two guides never agree.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Disagreement {
    pub number: String,
    pub id: ChannelId,
    /// How long both guides list something.
    pub compared_hours: f64,
    /// Share of that time with the same title in both, in percent.
    pub agreement_pct: f64,
    /// The provider that alone lists this channel (`exclusive_channels`).
    pub exclusive_to: Option<ProviderId>,
    /// What each guide says is on next, to check against the television.
    pub examples: Vec<Example>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Example {
    pub from: Timestamp,
    pub until: Timestamp,
    /// Provider name -> title.
    pub titles: BTreeMap<String, String>,
}

/// Compare one provider's guide with another's, channel by channel. `guide`
/// must already carry the reference's channel ids (`channels::align`).
/// Returns how many channels could be compared and those that never agree.
pub fn compare(
    guide: &ParsedWindow,
    reference: &[Observation],
    now: Timestamp,
) -> (usize, Vec<Disagreement>) {
    let ours = by_channel(&guide.observations);
    let theirs = by_channel(reference);
    let mut compared = 0;
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for c in &guide.channels {
        let id = crate::model::canonical_id(&c.call_sign);
        // One station can be on several numbers.
        if !seen.insert(id.clone()) {
            continue;
        }
        let (Some(a), Some(b)) = (ours.get(&id), theirs.get(&id)) else {
            continue;
        };
        let (mut both, mut same) = (SignedDuration::ZERO, SignedDuration::ZERO);
        let mut examples = Vec::new();
        for x in a {
            for y in b {
                let (from, until) = (x.start.max(y.start), x.end.min(y.end));
                if until <= from {
                    continue;
                }
                let shared = until.duration_since(from);
                both += shared;
                if normalize_title(&x.title) == normalize_title(&y.title) {
                    same += shared;
                } else if until > now && shared >= MIN_EXAMPLE {
                    examples.push(Example {
                        from,
                        until,
                        titles: [x, y]
                            .map(|o| (o.provider.0.clone(), o.title.clone()))
                            .into(),
                    });
                }
            }
        }
        if both < MIN_COMPARED {
            continue;
        }
        compared += 1;
        let agreement = same.as_secs_f64() / both.as_secs_f64();
        if agreement >= MAX_AGREEMENT {
            continue;
        }
        examples.sort_by_key(|e| e.from);
        examples.truncate(EXAMPLES);
        out.push(Disagreement {
            number: c.number.trim().to_owned(),
            id,
            compared_hours: (both.as_secs_f64() / 360.0).round() / 10.0,
            agreement_pct: (agreement * 1000.0).round() / 10.0,
            exclusive_to: None,
            examples,
        });
    }
    out.sort_by_key(|d| channel_number_key(&d.number));
    (compared, out)
}

/// Each channel's programmes, without repeats (a programme that crosses a
/// window border is in both windows' responses).
fn by_channel(observations: &[Observation]) -> HashMap<&ChannelId, Vec<&Observation>> {
    let mut seen = HashSet::new();
    let mut out: HashMap<_, Vec<_>> = HashMap::new();
    for o in observations {
        if seen.insert((&o.channel, o.start, o.end, &o.title)) {
            out.entry(&o.channel).or_default().push(o);
        }
    }
    out
}
