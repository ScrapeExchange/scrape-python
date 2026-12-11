//! Merging one partition: write the next base generation from the
//! published base plus the frozen delta.
//!
//! [`run`] owns a [`MergeJob`] and needs no `&Store`, so the server runs
//! it on a background thread. It reopens the base files named by the
//! job, streams the merge of the two sorted sources in ID order into
//! generation `current + 1` through [`write_generation`], with
//! `wal_cut = L` (the LSN the delta was frozen at), and reopens the
//! result. Publishing it is [`crate::store::Store::publish`]'s job.
//!
//! On an equal ID the delta wins: it is the same record or blob set as
//! of the freeze point, later than the base. Records keep their blob
//! entry only when the blob set is non-empty; [`write_generation`]
//! enforces `HAS_BLOBS` and computes the new header counts.

use std::collections::BTreeMap;
use std::collections::btree_map;
use std::io;
use std::iter::Peekable;
use std::sync::Arc;

use backlog_core::pacing::Pacer;

use crate::base::{Iter, PartitionBase, write_generation};
use crate::blobs::Blobs;
use crate::id::ChannelId;
use crate::record::Record;
use crate::store::{Channel, MergeDone, MergeJob};

/// Write generation `current + 1` of the job's partition from the base
/// plus the frozen delta, and return the opened new base.
pub fn run(job: MergeJob, pacer: &Arc<Pacer>) -> io::Result<MergeDone> {
    let base: PartitionBase =
        PartitionBase::open(&job.dir, job.partition, job.generation)?;
    let generation: u64 = job.generation + 1;
    let items: MergeIter<'_> = MergeIter::new(&base, &job.delta);
    write_generation(
        &job.dir,
        job.partition,
        generation,
        job.wal_cut,
        items,
        pacer,
    )?;
    let base: PartitionBase =
        PartitionBase::open(&job.dir, job.partition, generation)?;
    Ok(MergeDone {
        partition: job.partition,
        generation,
        wal_cut: job.wal_cut,
        base,
    })
}

/// The two sorted sources of a merge, interleaved by ID.
///
/// The base yields `(id, record)`; its blob entry is looked up when the
/// item is produced. The delta is a `BTreeMap`, so both sides are in
/// ascending ID order and on an equal ID the delta is taken.
struct MergeIter<'a> {
    base: &'a PartitionBase,
    base_iter: Peekable<Iter<'a>>,
    delta_iter: Peekable<btree_map::Iter<'a, ChannelId, Channel>>,
}

impl<'a> MergeIter<'a> {
    fn new(
        base: &'a PartitionBase,
        delta: &'a BTreeMap<ChannelId, Channel>,
    ) -> MergeIter<'a> {
        MergeIter {
            base,
            base_iter: base.iter().peekable(),
            delta_iter: delta.iter().peekable(),
        }
    }

    /// The base item of `id`, with its blob entry when it has one.
    fn base_item(&self, id: ChannelId) -> (ChannelId, Record, Option<Blobs>) {
        let (record, blobs): (Record, Option<Blobs>) = self
            .base
            .get(id)
            .expect("the base iterator yields ids the base can read");
        (id, record, blobs)
    }
}

impl Iterator for MergeIter<'_> {
    type Item = (ChannelId, Record, Option<Blobs>);

    fn next(&mut self) -> Option<Self::Item> {
        let base_next: Option<ChannelId> =
            self.base_iter.peek().map(|(id, _)| *id);
        let delta_next: Option<ChannelId> =
            self.delta_iter.peek().map(|(id, _)| **id);
        match (base_next, delta_next) {
            (None, None) => None,
            (Some(_), None) => {
                let (id, _) = self.base_iter.next()?;
                Some(self.base_item(id))
            }
            (None, Some(_)) => {
                let (id, channel) = self.delta_iter.next()?;
                Some((*id, channel.rec, channel_blobs(channel)))
            }
            (Some(base_id), Some(delta_id)) => {
                if base_id < delta_id {
                    let (id, _) = self.base_iter.next()?;
                    Some(self.base_item(id))
                } else {
                    // The delta wins on an equal ID.
                    if base_id == delta_id {
                        self.base_iter.next();
                    }
                    let (id, channel) = self.delta_iter.next()?;
                    Some((*id, channel.rec, channel_blobs(channel)))
                }
            }
        }
    }
}

/// The blob entry to write for a delta channel, or `None` when empty.
fn channel_blobs(channel: &Channel) -> Option<Blobs> {
    (!channel.blobs.is_empty()).then(|| channel.blobs.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blobs::BlobField;
    use crate::record::{Flags, State};
    use backlog_core::pacing::WritePacing;

    fn pacer() -> Arc<Pacer> {
        Pacer::new(WritePacing::default())
    }

    fn record(tier: u8) -> Record {
        Record {
            state: State::Scheduled,
            tier,
            ..Record::default()
        }
    }

    fn note(id: ChannelId) -> Blobs {
        let mut blobs: Blobs = Blobs::new();
        blobs
            .set(BlobField::Note, &format!("note {id}"))
            .expect("note fits");
        blobs
    }

    #[test]
    fn merge_interleaves_ids_in_order_and_delta_wins() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let p: u8 = 4;
        // The base has ids 1, 3 (with blobs) and 5.
        let base_items: Vec<(ChannelId, Record, Option<Blobs>)> = vec![
            (ChannelId(1), record(1), None),
            (ChannelId(3), record(3), Some(note(ChannelId(3)))),
            (ChannelId(5), record(5), None),
        ];
        write_generation(d.path(), p, 1, 0, base_items.into_iter(), &pacer())
            .unwrap();

        // The delta changes id 3 and adds ids 2 and 4.
        let mut delta: BTreeMap<ChannelId, Channel> = BTreeMap::new();
        for id in [2u128, 4] {
            delta.insert(
                ChannelId(id),
                Channel {
                    rec: record(10 + id as u8),
                    blobs: Blobs::new(),
                },
            );
        }
        delta.insert(
            ChannelId(3),
            Channel {
                rec: record(33),
                blobs: note(ChannelId(3)),
            },
        );

        let base: PartitionBase = PartitionBase::open(d.path(), p, 1).unwrap();
        let merged: Vec<(ChannelId, Record, Option<Blobs>)> =
            MergeIter::new(&base, &delta).collect();
        let ids: Vec<u128> = merged.iter().map(|(id, _, _)| id.0).collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5]);
        assert_eq!(merged[1].1.tier, 12);
        assert_eq!(merged[2].1.tier, 33, "the delta did not win on id 3");
        assert_eq!(merged[3].1.tier, 14);
        assert!(merged[2].2.is_some(), "delta blob entry was dropped");
        assert!(merged[0].2.is_none());
    }

    #[test]
    fn merge_clears_has_blobs_when_blobs_are_empty() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let p: u8 = 9;
        let mut with_blobs: Record = record(1);
        with_blobs.flags.insert(Flags::HAS_BLOBS);
        write_generation(
            d.path(),
            p,
            1,
            0,
            std::iter::once((
                ChannelId(1),
                with_blobs,
                Some(note(ChannelId(1))),
            )),
            &pacer(),
        )
        .unwrap();

        let mut delta: BTreeMap<ChannelId, Channel> = BTreeMap::new();
        delta.insert(
            ChannelId(1),
            Channel {
                rec: record(2),
                blobs: Blobs::new(),
            },
        );
        let base: PartitionBase = PartitionBase::open(d.path(), p, 1).unwrap();
        let merged: Vec<(ChannelId, Record, Option<Blobs>)> =
            MergeIter::new(&base, &delta).collect();
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].1.tier, 2);
        assert!(merged[0].2.is_none());
    }
}
