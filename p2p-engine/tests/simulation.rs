use p2p_netcode::{
    session_id, InMemoryNetwork, Node, NodeConfig, NodeEvent, PeerId, Radii, Tier, Vec3,
};

#[allow(clippy::too_many_arguments)]
fn spawn_with_bands(
    net: &InMemoryNetwork,
    seed_value: u64,
    session: u64,
    endpoint: &[u8],
    position: Vec3,
    seeds: Vec<Vec<u8>>,
    bootstrap: bool,
    mut config: NodeConfig,
    adaptive: bool,
) -> Node {
    let id = PeerId::from_u64(seed_value);
    config.session = session;
    config.bootstrap_seeds = seeds;
    config.advertise_as_bootstrap = bootstrap;
    config.band.enabled = adaptive;
    let transport = net.attach(id, session, endpoint.to_vec());
    let mut node = Node::new(id, config, Box::new(transport));
    node.set_position(position);
    node
}

#[allow(clippy::too_many_arguments)]
fn spawn(
    net: &InMemoryNetwork,
    seed_value: u64,
    session: u64,
    endpoint: &[u8],
    position: Vec3,
    seeds: Vec<Vec<u8>>,
    bootstrap: bool,
    config: NodeConfig,
) -> Node {
    // Most tests assert fixed tier boundaries; adaptive radii are tested
    // separately with explicit configs.
    spawn_with_bands(
        net, seed_value, session, endpoint, position, seeds, bootstrap, config, false,
    )
}

#[allow(clippy::too_many_arguments)]
fn spawn_adaptive(
    net: &InMemoryNetwork,
    seed_value: u64,
    session: u64,
    endpoint: &[u8],
    position: Vec3,
    seeds: Vec<Vec<u8>>,
    bootstrap: bool,
    config: NodeConfig,
) -> Node {
    spawn_with_bands(
        net, seed_value, session, endpoint, position, seeds, bootstrap, config, true,
    )
}

fn pid(seed_value: u64) -> PeerId {
    PeerId::from_u64(seed_value)
}

fn run(nodes: &mut [Node], start: u64, end: u64, step: u64) -> Vec<(PeerId, NodeEvent)> {
    let mut events = Vec::new();
    let mut t = start;
    while t <= end {
        for node in nodes.iter_mut() {
            let id = node.local_id();
            for event in node.tick(t) {
                events.push((id, event));
            }
        }
        t += step;
    }
    events
}

fn tier_of(node: &Node, peer: PeerId) -> Option<Tier> {
    node.peer_snapshot(peer).map(|p| p.tier)
}

fn is_active(node: &Node, peer: PeerId) -> bool {
    node.peer_snapshot(peer).map(|p| p.active).unwrap_or(false)
}

#[test]
fn nearby_peers_establish_realtime_and_share_state() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-a");

    let seed = spawn(
        &net,
        100,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let a = spawn(
        &net,
        1,
        session,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let b = spawn(
        &net,
        2,
        session,
        b"B",
        Vec3::new(30.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let c = spawn(
        &net,
        3,
        session,
        b"C",
        Vec3::new(5000.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );

    let mut nodes = vec![seed, a, b, c];
    run(&mut nodes, 0, 6000, 50);

    // Find nodes by id regardless of vector order after moves.
    let a_node = nodes.iter().find(|n| n.local_id() == pid(1)).unwrap();
    let b_node = nodes.iter().find(|n| n.local_id() == pid(2)).unwrap();

    assert!(
        is_active(a_node, pid(2)),
        "A should have an active connection to nearby B"
    );
    assert_eq!(tier_of(a_node, pid(2)), Some(Tier::RealTime));
    assert!(is_active(b_node, pid(1)));

    // The distant peer is not discovered (outside everyone's gossip radius).
    assert!(
        a_node.peer_snapshot(pid(3)).is_none(),
        "C is too far to be gossiped about"
    );

    // Publish game state on A; B should receive it with A's position attached.
    let a_index = nodes.iter().position(|n| n.local_id() == pid(1)).unwrap();
    nodes[a_index].set_position(Vec3::new(5.0, 1.0, 2.0));
    nodes[a_index].publish_state(b"vehicle-snapshot".to_vec());
    let events = run(&mut nodes, 6050, 6500, 50);

    let received = events.iter().any(|(node, event)| {
        *node == pid(2)
            && matches!(
                event,
                NodeEvent::StateReceived { owner, position, payload }
                    if *owner == pid(1) && *position == Vec3::new(5.0, 1.0, 2.0) && payload == b"vehicle-snapshot"
            )
    });
    assert!(
        received,
        "B should receive A's game state, carrying A's position"
    );
}

#[test]
fn peers_discover_each_other_when_they_move_close() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-move");

    let seed = spawn(
        &net,
        200,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let a = spawn(
        &net,
        10,
        session,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let c = spawn(
        &net,
        30,
        session,
        b"C",
        Vec3::new(8000.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let mut nodes = vec![seed, a, c];
    run(&mut nodes, 0, 5000, 50);

    {
        let a_node = nodes.iter().find(|n| n.local_id() == pid(10)).unwrap();
        assert!(a_node.peer_snapshot(pid(30)).is_none());
    }

    // C drives up next to A. The bootstrap seed learns C's new position from the
    // periodic Hello and then gossips it to A, which connects.
    let c_index = nodes.iter().position(|n| n.local_id() == pid(30)).unwrap();
    nodes[c_index].set_position(Vec3::new(70.0, 0.0, 0.0));
    run(&mut nodes, 5050, 16000, 50);

    let a_node = nodes.iter().find(|n| n.local_id() == pid(10)).unwrap();
    assert!(
        a_node.peer_snapshot(pid(30)).is_some(),
        "A should learn about C through gossip/bootstrap"
    );
    assert_eq!(tier_of(a_node, pid(30)), Some(Tier::RealTime));
    assert!(is_active(a_node, pid(30)));
}

#[test]
fn newcomer_discovers_a_far_cluster_through_the_seed() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-far-cluster");

    // The seed sits in the middle; a cluster lives 5km away at x=5000.
    let seed = spawn(
        &net,
        150,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let c1 = spawn(
        &net,
        151,
        session,
        b"C1",
        Vec3::new(5000.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let c2 = spawn(
        &net,
        152,
        session,
        b"C2",
        Vec3::new(5100.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let mut nodes = vec![seed, c1, c2];
    run(&mut nodes, 0, 4000, 50);

    // A newcomer spawns inside the cluster. Discovery consent must be evaluated
    // relative to the newcomer, not to the distant seed.
    let joiner = spawn(
        &net,
        153,
        session,
        b"J",
        Vec3::new(5050.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    nodes.push(joiner);
    run(&mut nodes, 4050, 12000, 50);

    let j = nodes.iter().find(|n| n.local_id() == pid(153)).unwrap();
    assert!(
        j.peer_snapshot(pid(151)).is_some(),
        "the seed should introduce the newcomer to its nearby cluster"
    );
    assert_eq!(tier_of(j, pid(151)), Some(Tier::RealTime));
}

#[test]
fn peer_radii_are_respected_even_if_we_could_reach_further() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-respect");

    let seed = spawn(
        &net,
        300,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let a = spawn(
        &net,
        40,
        session,
        b"A",
        Vec3::new(40.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    // B only wants realtime data inside 5m, low freq inside 10m, but is happy to
    // be discovered within 100m.
    let mut b_config = NodeConfig::new(session);
    b_config.upload_radii = Radii::new(5.0, 10.0, 100.0);
    b_config.download_radii = Radii::new(5.0, 10.0, 100.0);
    let b = spawn(
        &net,
        50,
        session,
        b"B",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        b_config,
    );

    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 4000, 50);

    let a_index = nodes.iter().position(|n| n.local_id() == pid(40)).unwrap();
    nodes[a_index].publish_state(b"should-not-be-delivered".to_vec());
    let events = run(&mut nodes, 4050, 6000, 50);

    let a_node = nodes.iter().find(|n| n.local_id() == pid(40)).unwrap();

    // A may discover B through gossip, but the effective tier is capped by B's
    // advertised bands: at 40m B only consents to gossip, not low-frequency data.
    let snapshot = a_node.peer_snapshot(pid(50)).expect("A should know B");
    assert_eq!(snapshot.tier, Tier::Gossip);
    assert!(snapshot.tier < Tier::LowFreq);

    let leaked = events.iter().any(|(node, event)| {
        *node == pid(50)
            && matches!(event, NodeEvent::StateReceived { owner, .. } if *owner == pid(40))
    });
    assert!(
        !leaked,
        "B must not receive game data it never consented to"
    );
}

#[test]
fn bandwidth_pressure_shrinks_radii_and_spare_bandwidth_grows_them() {
    fn run_hub(bandwidth_bps: u32) -> f32 {
        let net = InMemoryNetwork::new();
        let session = session_id("map-bandwidth");
        let seed = spawn(
            &net,
            400,
            session,
            b"seed",
            Vec3::ZERO,
            vec![],
            true,
            NodeConfig::new(session),
        );

        let mut hub_config = NodeConfig::new(session);
        hub_config.upload_bps = bandwidth_bps;
        hub_config.download_bps = 8_000_000;
        hub_config.burst_bytes = 2048;
        hub_config.band.enabled = true;
        let hub = spawn_adaptive(
            &net,
            500,
            session,
            b"HUB",
            Vec3::ZERO,
            vec![b"seed".to_vec()],
            false,
            hub_config,
        );

        let mut nodes = vec![seed, hub];
        for i in 0..6u64 {
            let pos = Vec3::new(80.0 + i as f32 * 10.0, 0.0, 0.0);
            let peer = spawn(
                &net,
                600 + i,
                session,
                format!("P{i}").as_bytes(),
                pos,
                vec![b"seed".to_vec()],
                false,
                NodeConfig::new(session),
            );
            nodes.push(peer);
        }
        run(&mut nodes, 0, 20_000, 50);
        nodes
            .iter()
            .find(|n| n.local_id() == pid(500))
            .unwrap()
            .upload_radii()
            .realtime
    }

    let low = run_hub(12_000);
    let high = run_hub(8_000_000);
    assert!(
        low < 100.0,
        "the realtime band should shrink under its one-third budget (got {low})"
    );
    assert!(
        high > low + 20.0,
        "spare bandwidth should keep a larger realtime band (low={low}, high={high})"
    );
}

#[test]
fn connection_cap_limits_active_peers_but_keeps_a_fallback_pool() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-cap");

    let seed = spawn(
        &net,
        700,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let mut hub_config = NodeConfig::new(session);
    hub_config.max_connections = 3;
    let hub = spawn(
        &net,
        800,
        session,
        b"HUB",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        hub_config,
    );

    let mut nodes = vec![seed, hub];
    for i in 0..5u64 {
        let pos = Vec3::new(300.0 + i as f32 * 10.0, 0.0, 0.0);
        let peer = spawn(
            &net,
            900 + i,
            session,
            format!("P{i}").as_bytes(),
            pos,
            vec![b"seed".to_vec()],
            false,
            NodeConfig::new(session),
        );
        nodes.push(peer);
    }
    run(&mut nodes, 0, 8000, 50);

    let hub_node = nodes.iter().find(|n| n.local_id() == pid(800)).unwrap();
    assert_eq!(hub_node.stats().active, 3, "active connections are capped");
    assert!(
        hub_node.stats().peers_known >= 6,
        "all nearby peers stay known as fallbacks"
    );
    // The seed sits at the same position and is mandatory; two nearest peers fill the rest.
    assert!(is_active(hub_node, pid(700)));
    assert!(is_active(hub_node, pid(900)));
    assert!(is_active(hub_node, pid(901)));
    assert!(!is_active(hub_node, pid(904)));
}

#[test]
fn different_session_keys_never_talk() {
    let net = InMemoryNetwork::new();
    let session_a = session_id("map-a");
    let session_b = session_id("map-b");

    let seed = spawn(
        &net,
        1000,
        session_a,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session_a),
    );
    let legit = spawn(
        &net,
        1001,
        session_a,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session_a),
    );
    let intruder = spawn(
        &net,
        1002,
        session_b,
        b"X",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session_b),
    );

    let mut nodes = vec![seed, legit, intruder];
    run(&mut nodes, 0, 4000, 50);

    let intruder_node = nodes.iter().find(|n| n.local_id() == pid(1002)).unwrap();
    assert_eq!(
        intruder_node.stats().peers_known,
        0,
        "wrong session key must not join"
    );
    let legit_node = nodes.iter().find(|n| n.local_id() == pid(1001)).unwrap();
    assert!(legit_node.stats().peers_known >= 1);
}

/// Two peers behind "NAT" (they may only talk to the seed) must still see each
/// other's vehicles once the seed relays for them.
#[test]
fn peers_behind_nat_still_share_state_through_the_seed_relay() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-nat");

    let hub_id = pid(2_000);
    let hub_config = {
        let mut config = NodeConfig::new(session);
        config.advertise_as_bootstrap = true;
        config.relay_for_others = true;
        config.max_connections = 64;
        config
    };
    let hub_transport = net.attach(hub_id, session, b"HUB".to_vec());
    let mut hub = Node::new(hub_id, hub_config, Box::new(hub_transport));
    hub.set_position(Vec3::ZERO);

    let a_id = pid(2_001);
    let mut a_config = NodeConfig::new(session);
    a_config.bootstrap_seeds = vec![b"HUB".to_vec()];
    a_config.relay_via = vec![b"HUB".to_vec()];
    let a_transport = net.attach_restricted(a_id, session, b"A".to_vec(), vec![b"HUB".to_vec()]);
    let mut a = Node::new(a_id, a_config, Box::new(a_transport));
    a.set_position(Vec3::ZERO);

    let b_id = pid(2_002);
    let mut b_config = NodeConfig::new(session);
    b_config.bootstrap_seeds = vec![b"HUB".to_vec()];
    b_config.relay_via = vec![b"HUB".to_vec()];
    let b_transport = net.attach_restricted(b_id, session, b"B".to_vec(), vec![b"HUB".to_vec()]);
    let mut b = Node::new(b_id, b_config, Box::new(b_transport));
    b.set_position(Vec3::new(20.0, 0.0, 0.0));

    let mut nodes = vec![hub, a, b];
    run(&mut nodes, 0, 15_000, 50);

    let a_node = nodes.iter().find(|n| n.local_id() == a_id).unwrap();
    let b_node = nodes.iter().find(|n| n.local_id() == b_id).unwrap();

    let about_b = a_node
        .peer_snapshot(b_id)
        .expect("A must learn about B via gossip");
    assert_eq!(about_b.tier, Tier::RealTime);
    assert!(
        about_b.active,
        "A must keep B active even though it is NATed"
    );
    assert!(
        a_node.stats().relayed >= 1,
        "A should be using the seed as a relay"
    );
    assert!(b_node.stats().relayed >= 1);
    assert!(b_node.peer_snapshot(a_id).is_some());

    // State has to flow both ways through the relay.
    let a_index = nodes.iter().position(|n| n.local_id() == a_id).unwrap();
    nodes[a_index].publish_state(b"via-relay".to_vec());
    let events = run(&mut nodes, 15_050, 17_000, 50);
    let received = events.iter().any(|(node, event)| {
        *node == b_id
            && matches!(
                event,
                NodeEvent::StateReceived { owner, payload, .. }
                    if *owner == a_id && payload == b"via-relay"
            )
    });
    assert!(received, "B must receive A's state through the relay");
}

/// Moving from the gossip band into the low-frequency band must promote the
/// connection and replay world state (spawns were not sent at gossip tier).
#[test]
fn gossip_peers_are_promoted_and_state_is_replayed() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-promote");

    let seed = spawn(
        &net,
        3_000,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let a = spawn(
        &net,
        3_001,
        session,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let b = spawn(
        &net,
        3_002,
        session,
        b"B",
        Vec3::new(1000.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 6_000, 50);

    {
        let a_node = nodes.iter().find(|n| n.local_id() == pid(3_001)).unwrap();
        let snapshot = a_node.peer_snapshot(pid(3_002)).expect("A knows B");
        assert_eq!(snapshot.tier, Tier::Gossip);
        assert!(snapshot.active, "gossip peers should stay connected");
    }

    // Publish while still gossip-only: B must not receive game state.
    let a_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(3_001))
        .unwrap();
    nodes[a_index].publish_state(b"before-promotion".to_vec());
    let events = run(&mut nodes, 6_050, 7_000, 50);
    assert!(
        !events.iter().any(|(node, event)| {
            *node == pid(3_002)
                && matches!(event, NodeEvent::StateReceived { owner, .. } if *owner == pid(3_001))
        }),
        "gossip tier must not receive vehicle state"
    );

    // B drives into the low-frequency band.
    let b_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(3_002))
        .unwrap();
    nodes[b_index].set_position(Vec3::new(200.0, 0.0, 0.0));
    let events = run(&mut nodes, 7_050, 9_000, 50);
    assert!(
        events.iter().any(|(node, event)| {
            *node == pid(3_001)
                && matches!(
                    event,
                    NodeEvent::Promoted { id, from_send, from_recv, to_send, to_recv }
                        if *id == pid(3_002)
                            && (*from_send == Tier::Gossip || *from_recv == Tier::Gossip)
                            && (*to_send >= Tier::LowFreq || *to_recv >= Tier::LowFreq)
                )
        }),
        "A should observe B's promotion to a data tier"
    );
    assert!(
        events.iter().any(|(node, event)| {
            *node == pid(3_002)
                && matches!(
                    event,
                    NodeEvent::Promoted { id, from_send, from_recv, to_send, to_recv }
                        if *id == pid(3_001)
                            && (*from_send == Tier::Gossip || *from_recv == Tier::Gossip)
                            && (*to_send >= Tier::LowFreq || *to_recv >= Tier::LowFreq)
                )
        }),
        "B should observe A's promotion too"
    );

    let a_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(3_001))
        .unwrap();
    nodes[a_index].publish_state(b"after-promotion".to_vec());
    let events = run(&mut nodes, 9_050, 10_000, 50);
    assert!(
        events.iter().any(|(node, event)| {
            *node == pid(3_002)
                && matches!(
                    event,
                    NodeEvent::StateReceived { owner, payload, .. }
                        if *owner == pid(3_001) && payload == b"after-promotion"
                )
        }),
        "B must receive state after promotion"
    );
}

/// Hole punching: two peers discover each other's public UDP endpoints through
/// the seed and then carry position updates over a direct UDP fast path.
#[test]
fn peers_establish_a_direct_udp_fast_path_through_the_seed() {
    let net = InMemoryNetwork::new();
    let fast_net = InMemoryNetwork::new();
    let session = session_id("map-punch");

    let seed_id = pid(4_000);
    let seed_config = {
        let mut config = NodeConfig::new(session);
        config.advertise_as_bootstrap = true;
        config.relay_for_others = true;
        config
    };
    let seed_main = net.attach(seed_id, session, b"seed".to_vec());
    let seed_fast = fast_net.attach(seed_id, session, b"seed-udp".to_vec());
    let mut seed = Node::new(seed_id, seed_config, Box::new(seed_main));
    seed.attach_fast_transport(Box::new(seed_fast));
    seed.set_position(Vec3::ZERO);

    let a_id = pid(4_001);
    let mut a_config = NodeConfig::new(session);
    a_config.bootstrap_seeds = vec![b"seed".to_vec()];
    a_config.relay_via = vec![b"seed".to_vec()];
    let a_main = net.attach(a_id, session, b"A".to_vec());
    let a_fast = fast_net.attach(a_id, session, b"A-udp".to_vec());
    let mut a = Node::new(a_id, a_config, Box::new(a_main));
    a.attach_fast_transport(Box::new(a_fast));
    a.set_position(Vec3::ZERO);

    let b_id = pid(4_002);
    let mut b_config = NodeConfig::new(session);
    b_config.bootstrap_seeds = vec![b"seed".to_vec()];
    b_config.relay_via = vec![b"seed".to_vec()];
    let b_main = net.attach(b_id, session, b"B".to_vec());
    let b_fast = fast_net.attach(b_id, session, b"B-udp".to_vec());
    let mut b = Node::new(b_id, b_config, Box::new(b_main));
    b.attach_fast_transport(Box::new(b_fast));
    b.set_position(Vec3::new(20.0, 0.0, 0.0));

    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 12_000, 50);

    let a_node = nodes.iter().find(|n| n.local_id() == a_id).unwrap();
    let b_node = nodes.iter().find(|n| n.local_id() == b_id).unwrap();
    assert!(
        a_node.peer_snapshot(seed_id).unwrap().fast,
        "A should have a fast path to the seed"
    );
    let about_b = a_node.peer_snapshot(b_id).expect("A knows B");
    assert!(about_b.fast, "A should have a fast path to B: {about_b:?}");
    assert!(b_node.peer_snapshot(a_id).unwrap().fast);
    assert!(
        a_node.stats().fast_messages_sent > 0,
        "position updates should use the fast path"
    );

    // Publish state and verify it still arrives (over the fast path because the
    // Update envelope is small).
    let a_index = nodes.iter().position(|n| n.local_id() == a_id).unwrap();
    nodes[a_index].publish_state(b"fast-path".to_vec());
    let events = run(&mut nodes, 12_050, 13_000, 50);
    assert!(
        events.iter().any(|(node, event)| {
            *node == b_id
                && matches!(
                    event,
                    NodeEvent::StateReceived { owner, payload, .. }
                        if *owner == a_id && payload == b"fast-path"
                )
        }),
        "B should receive A's state over the fast path"
    );
}

/// Upload and download radii are independent: a node can receive real-time data
/// from a peer while only consenting to gossip in the other direction.
#[test]
fn upload_and_download_bands_are_independent() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-directional");

    let seed = spawn(
        &net,
        5_000,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let mut a_config = NodeConfig::new(session);
    a_config.upload_radii = Radii::new(5.0, 10.0, 100.0);
    a_config.download_radii = Radii::default();
    let a = spawn(
        &net,
        5_001,
        session,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        a_config,
    );
    let b = spawn(
        &net,
        5_002,
        session,
        b"B",
        Vec3::new(40.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 6_000, 50);

    let a_node = nodes.iter().find(|n| n.local_id() == pid(5_001)).unwrap();
    let b_node = nodes.iter().find(|n| n.local_id() == pid(5_002)).unwrap();
    let a_about_b = a_node.peer_snapshot(pid(5_002)).expect("A knows B");
    assert_eq!(
        a_about_b.recv_tier,
        Tier::RealTime,
        "A wants real-time data from B"
    );
    assert_eq!(
        a_about_b.send_tier,
        Tier::Gossip,
        "A only uploads gossip at 40m"
    );
    let b_about_a = b_node.peer_snapshot(pid(5_001)).expect("B knows A");
    assert_eq!(
        b_about_a.send_tier,
        Tier::RealTime,
        "B uploads real-time data"
    );
    assert_eq!(b_about_a.recv_tier, Tier::Gossip, "B only receives gossip");

    let a_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(5_001))
        .unwrap();
    nodes[a_index].publish_state(b"from-a".to_vec());
    let events = run(&mut nodes, 6_050, 7_000, 50);
    assert!(
        !events.iter().any(|(node, event)| {
            *node == pid(5_002)
                && matches!(event, NodeEvent::StateReceived { owner, .. } if *owner == pid(5_001))
        }),
        "B must not receive data that A's upload radii exclude"
    );

    let b_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(5_002))
        .unwrap();
    nodes[b_index].publish_state(b"from-b".to_vec());
    let events = run(&mut nodes, 7_050, 8_000, 50);
    assert!(
        events.iter().any(|(node, event)| {
            *node == pid(5_001)
                && matches!(
                    event,
                    NodeEvent::StateReceived { owner, payload, .. }
                        if *owner == pid(5_002) && payload == b"from-b"
                )
        }),
        "A must receive B's data through its download radii"
    );
}

fn private_seed_config(session: u64) -> NodeConfig {
    let mut config = NodeConfig::new(session);
    config.advertise_as_bootstrap = true;
    config.relay_for_others = true;
    config.band.enabled = false;
    config.max_connections = 32;
    config
}

fn private_peer_config(session: u64) -> NodeConfig {
    let mut config = NodeConfig::new(session);
    config.private_mode = true;
    config.bootstrap_seeds = vec![b"seed".to_vec()];
    config.relay_via = vec![b"seed".to_vec()];
    config.band.enabled = false;
    config
}

/// A private peer advertises no endpoint and talks to everyone through the seed.
#[test]
fn private_peer_uses_the_seed_as_an_ip_hiding_proxy() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-private-proxy");
    let seed = spawn(
        &net,
        7_000,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        private_seed_config(session),
    );
    let mut a_config = NodeConfig::new(session);
    a_config.bootstrap_seeds = vec![b"seed".to_vec()];
    a_config.relay_via = vec![b"seed".to_vec()];
    let a = spawn(
        &net,
        7_001,
        session,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        a_config,
    );
    let mut b = spawn(
        &net,
        7_002,
        session,
        b"B",
        Vec3::new(30.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        private_peer_config(session),
    );
    b.set_hub_token("proxy-token");
    let mut seed = seed;
    seed.set_hidden_auth(true, vec!["proxy-token".to_string()]);
    let mut nodes = vec![seed, a, b];

    run(&mut nodes, 0, 8_000, 50);

    let seed_node = nodes.iter().find(|n| n.local_id() == pid(7_000)).unwrap();
    let a_node = nodes.iter().find(|n| n.local_id() == pid(7_001)).unwrap();
    let b_node = nodes.iter().find(|n| n.local_id() == pid(7_002)).unwrap();
    let b_at_seed = seed_node.peer_snapshot(pid(7_002)).expect("seed knows B");
    assert!(b_at_seed.relay_only, "B should be marked relay-only");
    assert!(
        b_at_seed.udp_endpoint.is_empty(),
        "private peer must not expose a UDP endpoint"
    );
    let b_at_a = a_node.peer_snapshot(pid(7_002)).expect("A knows B");
    assert!(b_at_a.relay_only);
    assert!(b_at_a.relayed, "A should reach B through the seed");
    assert!(
        b_at_a.udp_endpoint.is_empty(),
        "A must not learn a UDP endpoint for B"
    );
    let a_at_b = b_node.peer_snapshot(pid(7_001)).expect("B knows A");
    assert!(a_at_b.relayed, "B should reach A through the seed");

    let a_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(7_001))
        .unwrap();
    nodes[a_index].publish_state(b"from-a".to_vec());
    let b_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(7_002))
        .unwrap();
    nodes[b_index].publish_state(b"from-b".to_vec());
    let events = run(&mut nodes, 8_050, 10_000, 50);
    assert!(
        events.iter().any(|(node, event)| {
            *node == pid(7_002)
                && matches!(
                    event,
                    NodeEvent::StateReceived { owner, payload, .. }
                        if *owner == pid(7_001) && payload == b"from-a"
                )
        }),
        "private B should receive A's state through the relay"
    );
    assert!(
        events.iter().any(|(node, event)| {
            *node == pid(7_001)
                && matches!(
                    event,
                    NodeEvent::StateReceived { owner, payload, .. }
                        if *owner == pid(7_002) && payload == b"from-b"
                )
        }),
        "A should receive private B's state through the relay"
    );
}

/// Private peers without a valid token are refused by the seed; adding a valid
/// token later lets them join.
#[test]
fn private_proxy_account_is_enforced_by_the_seed() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-private-auth");
    let seed = spawn(
        &net,
        7_100,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        private_seed_config(session),
    );
    let a = spawn(
        &net,
        7_101,
        session,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let mut b = spawn(
        &net,
        7_102,
        session,
        b"B",
        Vec3::new(10.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        private_peer_config(session),
    );
    b.set_hub_token("wrong-token");
    let mut seed = seed;
    seed.set_hidden_auth(true, vec!["right-token".to_string()]);
    let mut nodes = vec![seed, a, b];

    let events = run(&mut nodes, 0, 4_000, 50);
    assert!(
        events.iter().any(|(node, event)| *node == pid(7_100)
            && matches!(event, NodeEvent::AuthRejected { id } if *id == pid(7_102))),
        "the seed should reject the invalid private token"
    );
    assert!(
        nodes
            .iter()
            .find(|n| n.local_id() == pid(7_100))
            .unwrap()
            .peer_snapshot(pid(7_102))
            .is_none(),
        "a rejected private peer should not be registered"
    );

    // Present the correct token and it can join.
    let b_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(7_102))
        .unwrap();
    nodes[b_index].set_hub_token("right-token");
    run(&mut nodes, 4_050, 9_000, 50);
    let seed_node = nodes.iter().find(|n| n.local_id() == pid(7_100)).unwrap();
    assert!(
        seed_node.peer_snapshot(pid(7_102)).is_some(),
        "the private peer should join once the token is valid"
    );
}

/// The dashboard's "add bootstrap" action works at runtime: a node with no
/// seed joins the swarm after the address is added.
#[test]
fn runtime_bootstrap_seed_and_hosting_toggle() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-runtime-bootstrap");
    let seed = spawn(
        &net,
        7_200,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        private_seed_config(session),
    );
    let b = spawn(
        &net,
        7_201,
        session,
        b"B",
        Vec3::new(20.0, 0.0, 0.0),
        vec![],
        false,
        NodeConfig::new(session),
    );
    let mut nodes = vec![seed, b];
    run(&mut nodes, 0, 500, 50);
    assert!(
        nodes
            .iter()
            .find(|n| n.local_id() == pid(7_201))
            .unwrap()
            .peer_snapshot(pid(7_200))
            .is_none(),
        "B should be alone before a bootstrap is added"
    );

    let b_index = nodes
        .iter()
        .position(|n| n.local_id() == pid(7_201))
        .unwrap();
    nodes[b_index].add_bootstrap_seed(b"seed".to_vec());
    assert!(!nodes[b_index].hosting());
    nodes[b_index].set_hosting(true);
    assert!(nodes[b_index].hosting());
    run(&mut nodes, 550, 4_000, 50);
    assert!(
        nodes[b_index].peer_snapshot(pid(7_200)).is_some(),
        "B should discover the seed added at runtime"
    );
}

#[test]
fn locate_is_forwarded_past_the_first_hop_and_deduplicated() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-locate");
    // A and B are far apart (outside each other's gossip radius); the seed
    // is the only peer both know, so it must forward A's Locate to B.
    let seed = spawn(
        &net, 160, session, b"seed", Vec3::ZERO, vec![], true, NodeConfig::new(session),
    );
    let a = spawn(
        &net, 161, session, b"A", Vec3::new(20_000.0, 0.0, 0.0),
        vec![b"seed".to_vec()], false, NodeConfig::new(session),
    );
    let b = spawn(
        &net, 162, session, b"B", Vec3::new(-20_000.0, 0.0, 0.0),
        vec![b"seed".to_vec()], false, NodeConfig::new(session),
    );
    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 3000, 50);

    let (ks, ka, kb) = (1u64 << 63, 0x10u64, 0x11u64);
    nodes[0].set_location_key(ks);
    nodes[0].set_peer_location_key(pid(161), Some(ka));
    nodes[0].set_peer_location_key(pid(162), Some(kb));
    nodes[1].set_location_key(ka);
    nodes[1].set_peer_location_key(pid(160), Some(ks));
    nodes[2].set_location_key(kb);
    nodes[2].set_peer_location_key(pid(160), Some(ks));

    assert_eq!(nodes[1].announce_location(ka, &[], 0), 1);
    let events = run(&mut nodes, 3050, 4000, 50);
    let at_b: Vec<&NodeEvent> = events
        .iter()
        .filter(|(id, e)| *id == pid(162) && matches!(e, NodeEvent::DhtReceived { .. }))
        .map(|(_, e)| e)
        .collect();
    assert!(
        matches!(at_b.as_slice(), [NodeEvent::DhtReceived { peer, key, ttl: 3, terminal: true, .. }]
            if *peer == pid(160) && *key == ka),
        "B should receive A's Locate forwarded by the seed: {at_b:?}"
    );
    assert_eq!(nodes[0].dht_stats().forwarded, 1);

    // The same announcement again within the window is dropped at the seed.
    nodes[1].announce_location(ka, &[], 0);
    run(&mut nodes, 4050, 5000, 50);
    assert_eq!(nodes[0].dht_stats().duplicates, 1);
    assert_eq!(nodes[0].dht_stats().forwarded, 1);
}

#[test]
fn mainline_addresses_are_tried_but_never_stored() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-transient");
    // A knows nobody; B is reachable at "B". "dead" answers nothing.
    let a = spawn(&net, 170, session, b"A", Vec3::ZERO, vec![], false, NodeConfig::new(session));
    let b = spawn(
        &net, 171, session, b"B", Vec3::new(30.0, 0.0, 0.0), vec![], false, NodeConfig::new(session),
    );
    let mut nodes = vec![a, b];
    run(&mut nodes, 0, 500, 50);
    nodes[0].add_transient_seed(b"B".to_vec());
    nodes[0].add_transient_seed(b"dead".to_vec());
    assert_eq!(nodes[0].transient_seed_count(), 2);
    run(&mut nodes, 550, 10_000, 50);

    let a = &nodes[0];
    assert!(a.peer_snapshot(pid(171)).is_some(), "A should connect to B");
    // Not kept as a bootstrap seed or relay, not written to the peer cache.
    assert!(a.config().bootstrap_seeds.is_empty());
    assert!(a.config().relay_via.is_empty());
    assert!(a.export_peers().iter().all(|p| p.descriptor.id != pid(171)));
    // Both addresses forgotten: B answered, "dead" gave up after 3 tries.
    assert_eq!(a.transient_seed_count(), 0);
    assert_eq!(a.transient_seed_stats(), (1, 1));
}

#[test]
fn far_location_dht_contacts_are_dialled_and_kept_alive() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-dht-keepalive");
    // A and B are 40 km apart: far outside every distance band, so no
    // Updates flow between them. They are each other's closest DHT contact.
    let seed = spawn(
        &net, 180, session, b"seed", Vec3::ZERO, vec![], true, NodeConfig::new(session),
    );
    let a = spawn(
        &net, 181, session, b"A", Vec3::new(20_000.0, 0.0, 0.0),
        vec![b"seed".to_vec()], false, NodeConfig::new(session),
    );
    let b = spawn(
        &net, 182, session, b"B", Vec3::new(-20_000.0, 0.0, 0.0),
        vec![b"seed".to_vec()], false, NodeConfig::new(session),
    );
    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 3000, 50);
    assert!(nodes[1].peer_snapshot(pid(182)).is_none(), "too far for normal dialling");

    let (ks, ka, kb) = (1u64 << 63, 0x10u64, 0x11u64);
    nodes[0].set_location_key(ks);
    nodes[0].set_peer_location_key(pid(181), Some(ka));
    nodes[0].set_peer_location_key(pid(182), Some(kb));
    nodes[1].set_location_key(ka);
    nodes[1].set_peer_location_key(pid(180), Some(ks));
    nodes[2].set_location_key(kb);
    nodes[2].set_peer_location_key(pid(180), Some(ks));

    // A's Locate ends at B, which dials A despite the distance.
    nodes[1].announce_location(ka, &[], 0);
    run(&mut nodes, 3050, 4500, 50);
    assert!(nodes[2].peer_snapshot(pid(181)).is_some(), "B should dial A");
    // The runtime sets keys from positions on Discovered; do the same here.
    nodes[1].set_peer_location_key(pid(182), Some(kb));
    nodes[2].set_peer_location_key(pid(181), Some(ka));

    // 40 s: far longer than the 15 s peer timeout.
    run(&mut nodes, 4550, 44_550, 50);
    assert!(nodes[1].peer_snapshot(pid(182)).is_some(), "A kept B");
    assert!(nodes[2].peer_snapshot(pid(181)).is_some(), "B kept A");
    assert!(nodes[1].dht_stats().keepalives > 0);
    assert!(nodes[1].dht_stats().keepalive_contacts >= 1);
}

/// A peer behind NAT: it can dial out, but nobody can open a connection to
/// it (its TCP port is not forwarded).
fn spawn_nat(
    net: &InMemoryNetwork,
    seed_value: u64,
    session: u64,
    endpoint: &[u8],
    position: Vec3,
    seeds: Vec<Vec<u8>>,
) -> Node {
    let id = PeerId::from_u64(seed_value);
    let mut config = NodeConfig::new(session);
    config.session = session;
    config.bootstrap_seeds = seeds;
    config.band.enabled = false;
    let transport = net.attach_nat(id, session, endpoint.to_vec());
    let mut node = Node::new(id, config, Box::new(transport));
    node.set_position(position);
    node
}

#[test]
fn open_peer_asks_a_nat_peer_found_by_findnode_to_dial_back() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-reverse");
    // A is behind NAT and only knows the seed. B's port is open. B's lookup
    // returns A (via the seed), but nothing ever tells A about B: A's key is
    // far from B's, so B's Locate stops at the seed. B cannot dial A, so it
    // asks A, through the seed, to dial it instead.
    let seed = spawn(
        &net, 190, session, b"seed", Vec3::ZERO, vec![], true, NodeConfig::new(session),
    );
    let a = spawn_nat(&net, 191, session, b"A", Vec3::new(20_000.0, 0.0, 0.0), vec![b"seed".to_vec()]);
    let b = spawn(
        &net, 192, session, b"B", Vec3::new(-20_000.0, 0.0, 0.0),
        vec![b"seed".to_vec()], false, NodeConfig::new(session),
    );
    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 3000, 50);
    assert!(nodes[1].peer_snapshot(pid(190)).is_some(), "A reaches the seed");
    assert!(nodes[1].peer_snapshot(pid(192)).is_none());

    let (ks, ka, kb) = (1u64 << 63, 0xC000_0000_0000_0000u64, 0x11u64);
    nodes[0].set_location_key(ks);
    nodes[0].set_peer_location_key(pid(191), Some(ka));
    nodes[0].set_peer_location_key(pid(192), Some(kb));
    nodes[1].set_location_key(ka);
    nodes[1].set_peer_location_key(pid(190), Some(ks));
    nodes[2].set_location_key(kb);
    nodes[2].set_peer_location_key(pid(190), Some(ks));
    assert_eq!(nodes[2].announce_location(kb, &[], 0), 1);
    run(&mut nodes, 3050, 15_000, 50);

    assert_eq!(nodes[1].dht_stats().received, 0, "A never hears B's Locate");
    assert!(nodes[2].dht_stats().connect_sent >= 1, "B's dials failed, so it asked");
    assert!(nodes[0].dht_stats().connect_forwarded >= 1, "the seed passed it to A");
    assert_eq!(nodes[1].dht_stats().connect_answered, 1);
    assert!(nodes[1].peer_snapshot(pid(192)).is_some(), "A dialled B back");
    assert!(nodes[2].peer_snapshot(pid(191)).is_some(), "B is connected to A");
}

#[test]
fn connect_request_follows_the_locate_path_back_over_two_hops() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-reverse-2hop");
    // A (NAT) - S1 - S2 (NAT) - B (open). A's Locate travels A -> S1 -> S2
    // -> B. B cannot dial A, and S2 (the peer that handed B the Locate) is
    // not connected to A, so S2 must route B's Connect back along the hop
    // the Locate arrived on. A's own lookup cannot reach B: S2 is NATed.
    let s1 = spawn(
        &net, 200, session, b"S1", Vec3::ZERO, vec![], true, NodeConfig::new(session),
    );
    let b = spawn(
        &net, 203, session, b"B", Vec3::new(-20_000.0, 0.0, 0.0), vec![], false, NodeConfig::new(session),
    );
    let s2 = spawn_nat(
        &net, 201, session, b"S2", Vec3::new(10.0, 0.0, 0.0),
        vec![b"S1".to_vec(), b"B".to_vec()],
    );
    let a = spawn_nat(&net, 202, session, b"A", Vec3::new(20_000.0, 0.0, 0.0), vec![b"S1".to_vec()]);
    let mut nodes = vec![s1, s2, a, b];
    run(&mut nodes, 0, 3000, 50);
    assert!(nodes[1].peer_snapshot(pid(200)).is_some(), "S2 reaches S1");
    assert!(nodes[1].peer_snapshot(pid(203)).is_some(), "S2 reaches B");
    assert!(nodes[1].peer_snapshot(pid(202)).is_none(), "S2 never meets A");
    assert!(nodes[2].peer_snapshot(pid(203)).is_none());

    let (k1, k2, ka, kb) = (1u64 << 63, 1u64 << 40, 0x10u64, 0x11u64);
    nodes[0].set_location_key(k1);
    nodes[0].set_peer_location_key(pid(201), Some(k2));
    nodes[0].set_peer_location_key(pid(202), Some(ka));
    nodes[1].set_location_key(k2);
    nodes[1].set_peer_location_key(pid(200), Some(k1));
    nodes[1].set_peer_location_key(pid(203), Some(kb));
    nodes[2].set_location_key(ka);
    nodes[2].set_peer_location_key(pid(200), Some(k1));
    nodes[3].set_location_key(kb);
    nodes[3].set_peer_location_key(pid(201), Some(k2));
    assert_eq!(nodes[2].announce_location(ka, &[], 0), 1);
    run(&mut nodes, 3050, 15_000, 50);

    assert!(nodes[3].dht_stats().received >= 1, "the Locate reached B");
    assert!(nodes[3].dht_stats().connect_sent >= 1);
    assert!(nodes[1].dht_stats().connect_forwarded >= 1, "S2 used the reverse route");
    assert!(nodes[0].dht_stats().connect_forwarded >= 1, "S1 delivered it to A");
    assert_eq!(nodes[2].dht_stats().connect_answered, 1);
    assert!(nodes[2].peer_snapshot(pid(203)).is_some(), "A dialled B back");
}

#[test]
fn two_players_play_when_only_one_has_its_tcp_port_open() {
    let net = InMemoryNetwork::new();
    let session = session_id("map-one-open");
    // No seed and no relay: Open has a forwarded port, Natted has none. They
    // find each other only through Mainline addresses.
    let open = spawn(&net, 210, session, b"Open", Vec3::ZERO, vec![], false, NodeConfig::new(session));
    let natted = spawn_nat(&net, 211, session, b"Natted", Vec3::new(30.0, 0.0, 0.0), vec![]);
    let mut nodes = vec![open, natted];
    run(&mut nodes, 0, 500, 50);

    // Open hears about Natted first: its dials fail and it gives up.
    nodes[0].add_transient_seed(b"Natted".to_vec());
    run(&mut nodes, 550, 10_000, 50);
    assert!(nodes[0].peer_snapshot(pid(211)).is_none());
    // Natted's next Mainline lookup returns Open, and it dials out.
    nodes[1].add_transient_seed(b"Open".to_vec());
    run(&mut nodes, 10_050, 14_000, 50);
    assert!(nodes[0].peer_snapshot(pid(211)).is_some(), "Open accepted Natted");
    assert!(nodes[1].peer_snapshot(pid(210)).is_some());

    // Reliable game messages flow both ways over Natted's outbound socket.
    assert!(nodes[0].send_app(pid(211), b"spawn-from-open".to_vec()));
    assert!(nodes[1].send_app(pid(210), b"spawn-from-natted".to_vec()));
    let events = run(&mut nodes, 14_050, 16_000, 50);
    let got = |at: u64, text: &[u8]| {
        events.iter().any(|(id, e)| {
            *id == pid(at) && matches!(e, NodeEvent::AppReceived { payload, .. } if payload == text)
        })
    };
    assert!(got(211, b"spawn-from-open"), "Natted received Open's message");
    assert!(got(210, b"spawn-from-natted"), "Open received Natted's message");

    // Both stay connected: Open's keepalives travel down the same socket.
    run(&mut nodes, 16_050, 60_000, 50);
    assert!(nodes[0].peer_snapshot(pid(211)).is_some());
    assert!(nodes[1].peer_snapshot(pid(210)).is_some());
}

/// Two NATed players and one reachable player who volunteers as a relay.
/// Nobody configures the volunteer as a relay: the NATed pair learn of each
/// other through it and pick it because it introduced them.
fn volunteer_relay_case(volunteer: bool) -> (Vec<Node>, Vec<(PeerId, NodeEvent)>) {
    let net = InMemoryNetwork::new();
    let session = session_id("map-volunteer");
    let mut open = spawn(&net, 300, session, b"Open", Vec3::ZERO, vec![], true, NodeConfig::new(session));
    open.set_relay_for_others(volunteer);
    let a = spawn_nat(&net, 301, session, b"A", Vec3::new(10.0, 0.0, 0.0), vec![b"Open".to_vec()]);
    let b = spawn_nat(&net, 302, session, b"B", Vec3::new(-10.0, 0.0, 0.0), vec![b"Open".to_vec()]);
    let mut nodes = vec![open, a, b];
    run(&mut nodes, 0, 15_000, 50);
    if nodes[1].peer_snapshot(pid(302)).is_some() {
        nodes[1].send_app(pid(302), b"spawn-from-a".to_vec());
        nodes[2].send_app(pid(301), b"spawn-from-b".to_vec());
    }
    let events = run(&mut nodes, 15_050, 18_000, 50);
    (nodes, events)
}

#[test]
fn nat_players_connect_through_a_volunteer_relay() {
    let (nodes, events) = volunteer_relay_case(true);
    assert!(nodes[1].peer_snapshot(pid(302)).is_some(), "A reached B");
    assert!(nodes[2].peer_snapshot(pid(301)).is_some(), "B reached A");
    assert!(nodes[0].stats().relay_forwarded > 0, "Open forwarded frames");
    let got = |at: u64, text: &[u8]| {
        events.iter().any(|(id, e)| {
            *id == pid(at) && matches!(e, NodeEvent::AppReceived { payload, .. } if payload == text)
        })
    };
    assert!(got(302, b"spawn-from-a"));
    assert!(got(301, b"spawn-from-b"));

    // Without the volunteer (and without UDP) the pair cannot meet.
    let (nodes, _) = volunteer_relay_case(false);
    assert!(nodes[1].peer_snapshot(pid(302)).is_none());
    assert_eq!(nodes[0].stats().relay_forwarded, 0);
}

/// A NATed node with a UDP fast path on a datagram network.
#[allow(clippy::too_many_arguments)]
fn spawn_nat_udp(
    net: &InMemoryNetwork,
    fast_net: &InMemoryNetwork,
    seed_value: u64,
    session: u64,
    name: &str,
    position: Vec3,
    seeds: Vec<Vec<u8>>,
) -> Node {
    let mut node = spawn_nat(net, seed_value, session, name.as_bytes(), position, seeds);
    let udp = format!("{name}-udp").into_bytes();
    node.attach_fast_transport(Box::new(fast_net.attach_nat(pid(seed_value), session, udp.clone())));
    node.set_fast_public_endpoint(udp);
    node
}

fn received_in_order(events: &[(PeerId, NodeEvent)], at: PeerId, expected: &[Vec<u8>]) -> bool {
    let got: Vec<&Vec<u8>> = events
        .iter()
        .filter_map(|(id, e)| match e {
            NodeEvent::AppReceived { payload, .. } if *id == at => Some(payload),
            _ => None,
        })
        .collect();
    got.len() == expected.len() && got.iter().zip(expected).all(|(a, b)| *a == b)
}

#[test]
fn nat_players_with_no_relay_play_over_punched_udp() {
    let net = InMemoryNetwork::new();
    let fast_net = InMemoryNetwork::new_datagram();
    // Lose one datagram in seven: the reliable channel must recover.
    fast_net.set_drop_every(7);
    let session = session_id("map-punch-reliable");
    // Open is reachable but does NOT relay. It only introduces A and B.
    let mut open = spawn(&net, 310, session, b"Open", Vec3::ZERO, vec![], true, NodeConfig::new(session));
    open.attach_fast_transport(Box::new(fast_net.attach(pid(310), session, b"Open-udp".to_vec())));
    open.set_fast_public_endpoint(b"Open-udp".to_vec());
    let a = spawn_nat_udp(&net, &fast_net, 311, session, "A", Vec3::new(10.0, 0.0, 0.0), vec![b"Open".to_vec()]);
    let b = spawn_nat_udp(&net, &fast_net, 312, session, "B", Vec3::new(-10.0, 0.0, 0.0), vec![b"Open".to_vec()]);
    let mut nodes = vec![open, a, b];
    run(&mut nodes, 0, 20_000, 50);
    assert!(nodes[1].peer_snapshot(pid(312)).is_some(), "A reached B over UDP");
    assert!(nodes[2].peer_snapshot(pid(311)).is_some(), "B reached A over UDP");
    assert_eq!(nodes[0].stats().relay_forwarded, 0, "nothing was relayed");

    // Spawn-sized reliable messages (several fragments each) arrive complete
    // and in order despite the loss.
    let messages: Vec<Vec<u8>> = (0..12u8).map(|i| vec![i; 3_000 + i as usize * 211]).collect();
    for m in &messages {
        assert!(nodes[1].send_app(pid(312), m.clone()));
    }
    let events = run(&mut nodes, 20_050, 26_000, 50);
    assert!(received_in_order(&events, pid(312), &messages), "B got every message in order");
    assert!(nodes[1].stats().rel_retransmits > 0, "loss was repaired by retransmission");
    assert!(nodes[2].stats().rel_messages_received >= messages.len() as u64);

    // They stay connected (keepalives on the punched path).
    run(&mut nodes, 26_050, 70_000, 50);
    assert!(nodes[1].peer_snapshot(pid(312)).is_some());
    assert!(nodes[2].peer_snapshot(pid(311)).is_some());
}

#[test]
fn nat_players_found_only_through_mainline_meet_over_udp() {
    let net = InMemoryNetwork::new();
    let fast_net = InMemoryNetwork::new_datagram();
    let session = session_id("map-mainline-udp");
    // No seed, no relay, no third player: each found the other's UDP address
    // in the Mainline DHT.
    let a = spawn_nat_udp(&net, &fast_net, 321, session, "A", Vec3::new(10.0, 0.0, 0.0), vec![]);
    let b = spawn_nat_udp(&net, &fast_net, 322, session, "B", Vec3::new(-10.0, 0.0, 0.0), vec![]);
    let mut nodes = vec![a, b];
    run(&mut nodes, 0, 1_000, 50);
    nodes[0].add_transient_punch(b"B-udp".to_vec());
    run(&mut nodes, 1_050, 3_000, 50);
    nodes[1].add_transient_punch(b"A-udp".to_vec());
    run(&mut nodes, 3_050, 10_000, 50);
    assert!(nodes[0].peer_snapshot(pid(322)).is_some(), "A reached B");
    assert!(nodes[1].peer_snapshot(pid(321)).is_some(), "B reached A");

    let messages = vec![b"spawn".to_vec(), vec![9; 5_000], b"delete".to_vec()];
    for m in &messages {
        assert!(nodes[1].send_app(pid(321), m.clone()));
    }
    let events = run(&mut nodes, 10_050, 13_000, 50);
    assert!(received_in_order(&events, pid(321), &messages));
}

// ---------------------------------------------------------------------------
// Symmetric NAT (port-modelling UDP simulator)
// ---------------------------------------------------------------------------

use p2p_netcode::{node::UdpNat, SimNat, UdpSim};

/// Two open players (R1, R2) and two NATed players A and B with the given UDP
/// NAT types. Nobody relays unless `relay` is set. Returns the nodes after
/// `until` ms and the events of a final message exchange A -> B.
fn nat_pair_case(
    a_nat: SimNat,
    b_nat: SimNat,
    relay: bool,
    until: u64,
) -> (Vec<Node>, Vec<(PeerId, NodeEvent)>) {
    let net = InMemoryNetwork::new();
    let sim = UdpSim::new();
    let session = session_id("map-symmetric");
    let mut nodes = Vec::new();
    for (n, nat, open) in [
        (400u64, SimNat::Open, true),
        (401, SimNat::Open, true),
        (402, a_nat, false),
        (403, b_nat, false),
    ] {
        let name = format!("N{n}");
        let seeds = if n == 400 { vec![] } else { vec![b"N400".to_vec()] };
        let position = Vec3::new((n - 400) as f32 * 10.0, 0.0, 0.0);
        let mut node = if open {
            spawn(&net, n, session, name.as_bytes(), position, seeds, n == 400, NodeConfig::new(session))
        } else {
            spawn_nat(&net, n, session, name.as_bytes(), position, seeds)
        };
        let ip = sim.add_host(nat);
        let udp = sim.bind(ip, 40_000, pid(n));
        node.set_fast_public_endpoint(udp.local_addr().to_string().into_bytes());
        node.attach_fast_transport(Box::new(udp));
        if relay && n == 400 {
            node.set_relay_for_others(true);
        }
        nodes.push(node);
    }
    run(&mut nodes, 0, until, 50);
    if nodes[2].peer_snapshot(pid(403)).is_some() {
        nodes[2].send_app(pid(403), vec![5; 4_000]);
    }
    let events = run(&mut nodes, until + 50, until + 4_000, 50);
    (nodes, events)
}

fn got_app(events: &[(PeerId, NodeEvent)], at: PeerId, len: usize) -> bool {
    events.iter().any(|(id, e)| {
        *id == at && matches!(e, NodeEvent::AppReceived { payload, .. } if payload.len() == len)
    })
}

#[test]
fn symmetric_nat_player_meets_a_cone_nat_player_by_birthday_punching() {
    let (nodes, events) = nat_pair_case(SimNat::Symmetric, SimNat::Cone, false, 60_000);
    assert_eq!(nodes[2].udp_nat(), UdpNat::Symmetric, "A detects its symmetric NAT");
    assert_eq!(nodes[3].udp_nat(), UdpNat::Cone, "B detects its cone NAT");
    assert!(nodes[2].peer_snapshot(pid(403)).is_some(), "A reached B");
    assert!(nodes[3].peer_snapshot(pid(402)).is_some(), "B reached A");
    assert!(nodes[2].peer_snapshot(pid(403)).unwrap().fast);
    assert!(nodes[2].stats().hard_sprays > 0 && nodes[3].stats().hard_probes > 0);
    assert_eq!(nodes[0].stats().relay_forwarded + nodes[1].stats().relay_forwarded, 0);
    assert!(got_app(&events, pid(403), 4_000), "reliable message crossed the punched path");
}

#[test]
fn two_cone_nat_players_punch_directly() {
    let (nodes, events) = nat_pair_case(SimNat::Cone, SimNat::Cone, false, 20_000);
    assert_eq!(nodes[2].udp_nat(), UdpNat::Cone);
    assert!(nodes[2].peer_snapshot(pid(403)).is_some());
    assert_eq!(nodes[3].stats().hard_probes, 0, "no birthday punching needed");
    assert!(got_app(&events, pid(403), 4_000));
}

#[test]
fn two_symmetric_nat_players_fall_back_to_a_volunteer_relay() {
    // Punching cannot work between two symmetric NATs.
    let (nodes, _) = nat_pair_case(SimNat::Symmetric, SimNat::Symmetric, false, 40_000);
    assert!(nodes[2].peer_snapshot(pid(403)).is_none());
    // A reachable volunteer carries them.
    let (nodes, events) = nat_pair_case(SimNat::Symmetric, SimNat::Symmetric, true, 40_000);
    assert!(nodes[2].peer_snapshot(pid(403)).is_some());
    assert!(nodes[0].stats().relay_forwarded > 0);
    assert!(got_app(&events, pid(403), 4_000));
}

/// A clean exit (dashboard Quit) says Bye: neighbours drop the leaver at once
/// instead of rendering its car until the silence timeout.
#[test]
fn leaving_peer_is_dropped_by_neighbours_immediately() {
    let net = InMemoryNetwork::new();
    let session = session_id("leave");
    let seed = spawn(
        &net,
        100,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        NodeConfig::new(session),
    );
    let a = spawn(
        &net,
        1,
        session,
        b"A",
        Vec3::ZERO,
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let b = spawn(
        &net,
        2,
        session,
        b"B",
        Vec3::new(30.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    );
    let mut nodes = vec![seed, a, b];
    run(&mut nodes, 0, 3000, 50);
    assert!(nodes[2].peer_snapshot(pid(1)).is_some(), "B should know A");

    let mut a = nodes.remove(1);
    assert!(a.leave() >= 2, "A tells the seed and B");
    let _ = a.tick(3050);
    drop(a);

    // Far shorter than any silence timeout.
    let events = run(&mut nodes, 3050, 3250, 50);
    assert!(
        events.iter().any(|(at, event)| *at == pid(2)
            && matches!(event, NodeEvent::Disconnected { id, .. } if *id == pid(1))),
        "B should see A leave"
    );
    assert!(nodes[1].peer_snapshot(pid(1)).is_none());
}

/// A crowd: 200 players over 600 m x 600 m around the seed. A newcomer far
/// away drives into one corner of it. Gossip hands out the descriptors
/// nearest to the asker (not an arbitrary 32 of them), so within a few gossip
/// rounds it is connected to the players actually around it, its candidate
/// map stays bounded, and nobody far from it is kept as a plain candidate.
#[test]
fn newcomer_driving_into_a_crowd_finds_its_nearest_neighbours() {
    let net = InMemoryNetwork::new();
    let session = session_id("crowd");
    // A hub-sized seed: at the 96 KB/s player default, 200 neighbours swamp
    // its reliable backlog and bootstrap answers are dropped (a separate
    // hotspot problem; this test is about which peers gossip hands out).
    let mut seed_config = NodeConfig::new(session);
    seed_config.upload_bps = 4 * 1024 * 1024;
    let seed = spawn(
        &net,
        1,
        session,
        b"seed",
        Vec3::ZERO,
        vec![],
        true,
        seed_config,
    );
    let mut nodes = vec![seed];
    let mut crowd: Vec<(PeerId, Vec3)> = Vec::new();
    for i in 0..200u64 {
        // Deterministic spread: a 20 x 10 grid, 30 m x 60 m apart, jittered.
        let x = -300.0 + (i % 20) as f32 * 30.0 + (i * 7 % 11) as f32;
        let y = -300.0 + (i / 20) as f32 * 60.0 + (i * 13 % 17) as f32;
        let position = Vec3::new(x, y, 0.0);
        crowd.push((pid(1000 + i), position));
        nodes.push(spawn(
            &net,
            1000 + i,
            session,
            format!("C{i}").as_bytes(),
            position,
            vec![b"seed".to_vec()],
            false,
            NodeConfig::new(session),
        ));
    }
    let newcomer = pid(5);
    nodes.push(spawn(
        &net,
        5,
        session,
        b"NEW",
        Vec3::new(9000.0, 0.0, 0.0),
        vec![b"seed".to_vec()],
        false,
        NodeConfig::new(session),
    ));
    run(&mut nodes, 0, 6000, 50);

    let target = Vec3::new(280.0, 280.0, 0.0);
    nodes.last_mut().unwrap().set_position(target);
    run(&mut nodes, 6050, 20000, 50);

    let node = nodes.last().unwrap();
    let mut by_distance = crowd.clone();
    by_distance.sort_by(|a, b| a.1.distance(target).total_cmp(&b.1.distance(target)));
    let nearest: Vec<PeerId> = by_distance.iter().take(8).map(|(id, _)| *id).collect();
    let connected = nearest
        .iter()
        .filter(|id| node.peer_snapshot(**id).is_some())
        .count();
    assert_eq!(connected, 8, "newcomer connected to {connected} of its 8 nearest");
    assert!(nearest.iter().all(|id| is_active(node, *id)), "nearest are active");
    let stats = node.stats();
    assert!(stats.active <= 32 + 64, "active {}", stats.active);
    assert!(stats.candidates <= 4096, "candidates {}", stats.candidates);
}
