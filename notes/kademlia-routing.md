# Kademlia routing

Implemented a proper Kademlia-style node-discovery layer on top of the 64-bit
location keys.

- **44 routing buckets**, one for each bit at which a contact can differ.
- **K = 8** contacts per bucket.
- **64-bit keyspace**; local key is the current quadtree address.
- Bucket index is the highest differing bit (`ilog2(local_key ^ peer_key)`).
- Contacts are inserted/removed when peer location keys change.
- **FindNode** asks a peer for its closest known contacts to a target key.
- **FindNodeResponse** includes each contact's key plus descriptor.
- Lookup is iterative: ALPHA=3, MAX_LOOKUP_QUERIES=32, starts on each local
  location announcement.
- Returned contacts are added as candidates, queried if closer, and queued for
  direct Hellos.
- Existing `Locate` announcements remain for terminal location bootstrap.
- Dashboard DHT panel now shows non-empty/total buckets, stored contacts and
  FindNode sent/received counts.
