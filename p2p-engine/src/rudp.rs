//! Reliable, ordered delivery over the lossy UDP fast path.
//!
//! Two players who are both behind NAT cannot open a TCP connection to each
//! other, but they can usually hole-punch a UDP path. This module carries
//! the reliable traffic (spawns, edits, deletes, handshakes, gossip) over
//! that path: every message is split into numbered fragments, the receiver
//! acknowledges what it has (cumulative `next` plus a 64-bit selective
//! bitmap), and the sender retransmits anything unacknowledged after a
//! round-trip-based timeout. Fragments are delivered strictly in order, so
//! a spawn can never overtake an earlier delete for the same car.
//!
//! A sender starts a fresh *epoch* (a random channel id, sequence restarting
//! at 0) whenever it opens a channel. The receiver switches to a new epoch
//! only on its first fragment and never goes back to an epoch it has left,
//! so a channel that broke and was re-opened cannot replay old fragments.
//!
//! The state machines here do no I/O; [`crate::Node`] drives them.

use std::collections::{BTreeMap, VecDeque};

/// Payload bytes per fragment. With the envelope header this keeps every
/// datagram under [`crate::node`]'s 1200-byte fast-path limit.
pub const CHUNK: usize = 1000;
/// Fragments in flight (sent, unacknowledged) per peer.
const WINDOW: usize = 64;
/// Out-of-order fragments the receiver buffers ahead of the next expected one.
const RECV_AHEAD: u64 = 256;
/// Largest message the channel accepts (fragments * CHUNK = 4 MB).
pub const MAX_FRAGMENTS: usize = 4096;
/// Fragments queued for sending per peer; beyond this, new messages are refused.
const MAX_QUEUED: usize = 16_384;
const INITIAL_RTO_MS: u64 = 300;
const MIN_RTO_MS: u64 = 100;
const MAX_RTO_MS: u64 = 2_000;
/// A fragment sent this many times without an ack ends the channel.
pub const MAX_TRIES: u32 = 10;
/// Epochs a receiver remembers having left.
const RETIRED_EPOCHS: usize = 8;

#[derive(Clone, Debug, PartialEq)]
pub struct Fragment {
    pub seq: u64,
    pub index: u16,
    pub count: u16,
    pub data: Vec<u8>,
}

struct InFlight {
    fragment: Fragment,
    sent_ms: u64,
    tries: u32,
}

/// The sending half of a channel to one peer.
pub struct RelOut {
    epoch: u64,
    next_seq: u64,
    /// Not yet sent.
    queue: VecDeque<Fragment>,
    inflight: BTreeMap<u64, InFlight>,
    /// Whole messages not yet fully acknowledged: (last fragment seq, bytes).
    /// Kept so they can be re-sent another way if the channel breaks.
    messages: VecDeque<(u64, Vec<u8>)>,
    srtt_ms: Option<f32>,
    rto_ms: u64,
    pub retransmits: u64,
}

/// The channel gave up: a fragment went unacknowledged [`MAX_TRIES`] times.
#[derive(Debug, PartialEq, Eq)]
pub struct GaveUp;

impl RelOut {
    pub fn new(epoch: u64) -> Self {
        Self {
            epoch,
            next_seq: 0,
            queue: VecDeque::new(),
            inflight: BTreeMap::new(),
            messages: VecDeque::new(),
            srtt_ms: None,
            rto_ms: INITIAL_RTO_MS,
            retransmits: 0,
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Nothing queued or awaiting acknowledgement.
    pub fn idle(&self) -> bool {
        self.queue.is_empty() && self.inflight.is_empty()
    }

    /// Queue one message. Returns false if it is too large or the backlog is
    /// full; the caller should then treat it as undeliverable on this path.
    pub fn push(&mut self, message: Vec<u8>) -> bool {
        let count = message.len().div_ceil(CHUNK).max(1);
        if count > MAX_FRAGMENTS || self.queue.len() + count > MAX_QUEUED {
            return false;
        }
        for index in 0..count {
            let start = index * CHUNK;
            let end = (start + CHUNK).min(message.len());
            self.queue.push_back(Fragment {
                seq: self.next_seq,
                index: index as u16,
                count: count as u16,
                data: message[start..end].to_vec(),
            });
            self.next_seq += 1;
        }
        self.messages.push_back((self.next_seq - 1, message));
        true
    }

    /// Fragments to put on the wire now: retransmissions first, then new
    /// fragments while the window has room. `budget` is asked for each
    /// fragment's size and returning false stops sending for this round.
    pub fn poll(
        &mut self,
        now: u64,
        budget: &mut dyn FnMut(usize) -> bool,
    ) -> Result<Vec<Fragment>, GaveUp> {
        let mut out = Vec::new();
        let rto = self.rto_ms;
        for flight in self.inflight.values_mut() {
            let backoff = rto.saturating_mul(1 << (flight.tries.saturating_sub(1)).min(4));
            if now.saturating_sub(flight.sent_ms) < backoff.min(MAX_RTO_MS * 4) {
                continue;
            }
            if flight.tries >= MAX_TRIES {
                return Err(GaveUp);
            }
            if !budget(flight.fragment.data.len()) {
                return Ok(out);
            }
            flight.tries += 1;
            flight.sent_ms = now;
            self.retransmits += 1;
            out.push(flight.fragment.clone());
        }
        while self.inflight.len() < WINDOW {
            let Some(fragment) = self.queue.front() else {
                break;
            };
            if !budget(fragment.data.len()) {
                break;
            }
            let fragment = self.queue.pop_front().expect("front exists");
            out.push(fragment.clone());
            self.inflight.insert(
                fragment.seq,
                InFlight {
                    fragment,
                    sent_ms: now,
                    tries: 1,
                },
            );
        }
        Ok(out)
    }

    /// Apply an acknowledgement for this channel's epoch.
    pub fn on_ack(&mut self, epoch: u64, next: u64, bits: u64, now: u64) {
        if epoch != self.epoch {
            return;
        }
        let acked: Vec<u64> = self
            .inflight
            .keys()
            .copied()
            .filter(|seq| {
                *seq < next || {
                    let offset = seq.wrapping_sub(next + 1);
                    *seq > next && offset < 64 && bits & (1 << offset) != 0
                }
            })
            .collect();
        for seq in acked {
            if let Some(flight) = self.inflight.remove(&seq) {
                // Karn: only first transmissions give a clean RTT sample.
                if flight.tries == 1 {
                    let sample = now.saturating_sub(flight.sent_ms) as f32;
                    let srtt = match self.srtt_ms {
                        Some(srtt) => srtt * 0.875 + sample * 0.125,
                        None => sample,
                    };
                    self.srtt_ms = Some(srtt);
                    self.rto_ms = ((srtt * 2.0) as u64 + 40).clamp(MIN_RTO_MS, MAX_RTO_MS);
                }
            }
        }
        // A message is done once none of its fragments is queued or in flight.
        let lowest_open = self
            .inflight
            .keys()
            .next()
            .copied()
            .or_else(|| self.queue.front().map(|f| f.seq))
            .unwrap_or(self.next_seq);
        while self
            .messages
            .front()
            .map(|(last, _)| *last < lowest_open)
            .unwrap_or(false)
        {
            self.messages.pop_front();
        }
    }

    /// Messages that were not fully acknowledged, oldest first. Used when the
    /// channel breaks so they can still be delivered another way. The receiver
    /// may already have some of them; game messages are idempotent by entity
    /// id and sequence, so a duplicate is harmless where a loss is not.
    pub fn into_unacked(self) -> Vec<Vec<u8>> {
        self.messages.into_iter().map(|(_, bytes)| bytes).collect()
    }
}

/// The receiving half of a channel from one peer.
#[derive(Default)]
pub struct RelIn {
    epoch: Option<u64>,
    retired: VecDeque<u64>,
    next: u64,
    buffer: BTreeMap<u64, Fragment>,
    partial: Vec<u8>,
    partial_next_index: u16,
    ack_due: bool,
}

impl RelIn {
    /// Accept one fragment; returns the messages it completed, in order.
    pub fn on_fragment(&mut self, epoch: u64, fragment: Fragment) -> Vec<Vec<u8>> {
        if fragment.count == 0
            || fragment.index >= fragment.count
            || fragment.count as usize > MAX_FRAGMENTS
        {
            return Vec::new();
        }
        if self.epoch != Some(epoch) {
            // A new channel starts at sequence 0; an epoch we left never
            // comes back (its fragments may still be in the network).
            if fragment.seq != 0 || self.retired.contains(&epoch) {
                return Vec::new();
            }
            if let Some(old) = self.epoch.replace(epoch) {
                self.retired.push_back(old);
                while self.retired.len() > RETIRED_EPOCHS {
                    self.retired.pop_front();
                }
            }
            self.next = 0;
            self.buffer.clear();
            self.partial.clear();
            self.partial_next_index = 0;
        }
        self.ack_due = true;
        if fragment.seq < self.next || fragment.seq >= self.next + RECV_AHEAD {
            return Vec::new();
        }
        self.buffer.insert(fragment.seq, fragment);
        let mut done = Vec::new();
        while let Some(fragment) = self.buffer.remove(&self.next) {
            self.next += 1;
            if fragment.index == 0 {
                self.partial.clear();
                self.partial_next_index = 0;
            }
            if fragment.index != self.partial_next_index {
                // Out of step (should not happen in order); resync on the next
                // message start.
                self.partial.clear();
                self.partial_next_index = 0;
                continue;
            }
            self.partial.extend_from_slice(&fragment.data);
            self.partial_next_index += 1;
            if fragment.index + 1 == fragment.count {
                done.push(std::mem::take(&mut self.partial));
                self.partial_next_index = 0;
            }
        }
        done
    }

    /// The acknowledgement to send, if one is due: (epoch, next, bits).
    pub fn take_ack(&mut self) -> Option<(u64, u64, u64)> {
        if !self.ack_due {
            return None;
        }
        self.ack_due = false;
        let epoch = self.epoch?;
        let mut bits = 0u64;
        for seq in self.buffer.keys() {
            let offset = seq.wrapping_sub(self.next + 1);
            if *seq > self.next && offset < 64 {
                bits |= 1 << offset;
            }
        }
        Some((epoch, self.next, bits))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(_: usize) -> bool {
        true
    }

    /// Run a sender and receiver against each other, dropping every fragment
    /// and ack whose running index satisfies `lose`.
    fn exchange(messages: &[Vec<u8>], lose: impl Fn(usize) -> bool) -> (Vec<Vec<u8>>, u64) {
        let mut out = RelOut::new(7);
        let mut inp = RelIn::default();
        for m in messages {
            assert!(out.push(m.clone()));
        }
        let mut got = Vec::new();
        let mut n = 0usize;
        let mut now = 0u64;
        while !out.idle() && now < 120_000 {
            let frags = out.poll(now, &mut all).expect("channel alive");
            for f in frags {
                n += 1;
                if !lose(n) {
                    got.extend(inp.on_fragment(7, f));
                }
            }
            now += 20;
            if let Some((e, next, bits)) = inp.take_ack() {
                n += 1;
                if !lose(n) {
                    out.on_ack(e, next, bits, now);
                }
            }
        }
        (got, out.retransmits)
    }

    #[test]
    fn delivers_large_messages_in_order_without_loss() {
        let messages: Vec<Vec<u8>> = (0..20u8)
            .map(|i| vec![i; 1 + (i as usize) * 700])
            .collect();
        let (got, retransmits) = exchange(&messages, |_| false);
        assert_eq!(got, messages);
        assert_eq!(retransmits, 0);
    }

    #[test]
    fn recovers_from_heavy_loss_in_order() {
        let messages: Vec<Vec<u8>> = (0..30u8).map(|i| vec![i; 2500]).collect();
        // Lose every third datagram, data and acks alike.
        let (got, retransmits) = exchange(&messages, |n| n % 3 == 0);
        assert_eq!(got, messages);
        assert!(retransmits > 0);
    }

    #[test]
    fn gives_up_when_nothing_is_acknowledged() {
        let mut out = RelOut::new(1);
        out.push(b"spawn".to_vec());
        let mut now = 0;
        let mut result = Ok(Vec::new());
        while result.is_ok() && now < 600_000 {
            result = out.poll(now, &mut all);
            now += 50;
        }
        assert_eq!(result, Err(GaveUp));
        assert_eq!(out.into_unacked(), vec![b"spawn".to_vec()]);
    }

    #[test]
    fn receiver_switches_epoch_only_at_a_channel_start_and_never_back() {
        let frag = |seq, data: &[u8]| Fragment {
            seq,
            index: 0,
            count: 1,
            data: data.to_vec(),
        };
        let mut inp = RelIn::default();
        assert!(inp.on_fragment(1, frag(1, b"x")).is_empty(), "must start at 0");
        assert_eq!(inp.on_fragment(1, frag(0, b"a")), vec![b"a".to_vec()]);
        assert_eq!(inp.on_fragment(2, frag(0, b"b")), vec![b"b".to_vec()]);
        // A late fragment of the old epoch must not reset the new one.
        assert!(inp.on_fragment(1, frag(0, b"a")).is_empty());
        assert_eq!(inp.on_fragment(2, frag(1, b"c")), vec![b"c".to_vec()]);
        // Duplicates are dropped but still acknowledged.
        assert!(inp.on_fragment(2, frag(1, b"c")).is_empty());
        assert_eq!(inp.take_ack(), Some((2, 2, 0)));
    }

    #[test]
    fn unacked_messages_are_returned_when_the_channel_breaks() {
        let mut out = RelOut::new(3);
        out.push(vec![1; 10]);
        out.push(vec![2; 2500]);
        let frags = out.poll(0, &mut all).unwrap();
        assert_eq!(frags.len(), 4);
        // Only the first message and the first fragment of the second arrive.
        out.on_ack(3, 2, 0, 10);
        assert_eq!(out.into_unacked(), vec![vec![2; 2500]]);
    }
}
