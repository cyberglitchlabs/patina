---
status: accepted
---

# The HDHomeRun guide is a daily snapshot that borrows Gracenote's channel ids

The second provider is SiliconDust's XMLTV API, chosen because it is free for HDHomeRun owners and documented. It differs from Gracenote in two ways that the design has to absorb.

**It answers with everything at once.** A provider says how it delivers (`Delivery::Windows` or `Delivery::Snapshot`). A snapshot has one stored state per lineup, under a fixed key in the year 9999 so the janitor's "windows long over" rule never drops it, and is due 20 to 28 hours after its last success. Slicing one download into six-hour windows was rejected: each window would charge the budget for a request that was never sent.

**It names stations its own way.** The master guide is keyed by an id made from the call sign, so before ingest a channel whose call sign Gracenote does not know takes the call sign of the Gracenote channel with the same number. Call sign goes first because the two disagree about some numbers. Only lineups that share a source are compared. Feeds list Gracenote's channels first and add only the numbers it lacks. Keying the merge on channel number instead was rejected: ids are persisted and Jellyfin's mappings hang off them (ADR 0001).

**It only fills gaps.** The first live run had both providers' listings in one channel with different times, and arbitration by score mixed them: a winner's times overlapped the neighbouring slot, and some stations carried different programming in each guide. So the second provider is a fallback (`Scorer::is_fallback`), ranked below the others whatever it scores. This departs from the design spec's "highest score wins" (decision 11). Merging by score with stricter overlap rules was rejected: it would still mix two disagreeing schedules on one station.

**Except on channels the user names.** Gracenote has been seen listing another station's programmes on a channel, checked against the television. No score can tell which guide is right, so `exclusive_channels` gives such a channel to HDHomeRun alone (`Scorer::is_excluded`). Gap filling from Gracenote was rejected there, since what it would fill with is wrong. Patina finds candidates by comparing the raw responses and only reports them (`disagree`).

## Consequences

Where Gracenote is stale, after a long outage for instance, a newer HDHomeRun listing does not replace it.

SiliconDust's data is reported to come from Gracenote too, so the cross-provider agreement signal stays at weight 0 and unconnected: two copies agreeing proves little.

Renaming depends on Gracenote's stored channel list, which the janitor drops after 30 days unseen. After an outage that long, HDHomeRun channels go back to their own names, and Jellyfin may need mapping again.

The XMLTV parser needs `roxmltree` at run time, not only in tests.
