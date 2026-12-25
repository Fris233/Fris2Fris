use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicU8, Ordering};
use std::{io, thread};
use std::time::{Duration, Instant};
use rand::seq::SliceRandom;
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::SeedableRng;
use Fris2Fris::protocol;
use Fris2Fris::protocol::ChunkSize;

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd, Copy, Clone)]
struct Peer {
    rtt: u32,
    id: u8,
    addr: SocketAddr,
    chunkBitMap: [u8; protocol::NumberOfChunks as usize/8],
    lastSentHeartbeat: (u8, Instant),
    consecutiveTimeouts: u8
}

static SEQ_NUM: AtomicU8 = AtomicU8::new(0);

/* region Helper Functions */
fn nextSeqNum() -> u8 {
    SEQ_NUM.fetch_add(1, Ordering::SeqCst)
}

fn GetRarestChunk(chunkBitMap: &[u8; protocol::NumberOfChunks as usize/8], peers: &Vec<Peer>, timeSinceLastRequest: &[(u8, u8, Instant); protocol::NumberOfChunks as usize]) -> (bool, Option<(u8, u8, Peer)>) {
    let mut rarestChunk: Option<(u8, u8, Peer)> = None;
    let mut done: bool = true;
    for chunkNumber in 0..=(protocol::NumberOfChunks-1) as u8 {
        if(!HaveChunk(chunkBitMap, chunkNumber)) {
            done = false;
            if(timeSinceLastRequest[chunkNumber as usize].2.elapsed().as_millis() < protocol::Timeout as u128) {continue;}
            let mut availability: u8 = 0;
            let mut bestPeer: Option<Peer> = None;
            for peer in peers {
                if(HaveChunk(&peer.chunkBitMap, chunkNumber)) {
                    availability += 1;
                    if(bestPeer.is_none() || bestPeer.unwrap().rtt > peer.rtt) {
                        bestPeer = Some(*peer);
                    }
                }
            }
            if availability == 0 {continue;}
            if rarestChunk.is_none() || rarestChunk.unwrap().0 > availability {
                rarestChunk = Option::from((availability, chunkNumber, bestPeer.unwrap()));
            }
        }
    }
    (done, rarestChunk)
}

fn HaveChunk(chunkBitMap: &[u8; protocol::NumberOfChunks as usize/8], chunkNumber: u8) -> bool {(chunkBitMap[chunkNumber as usize / 8] & (1u8 << (chunkNumber % 8))) != 0}

fn AdvertiseChunks(chunkBitMap: &[u8; protocol::NumberOfChunks as usize/8], peers: &BinaryHeap<Reverse<Peer>>, peerId: u8, socket: &Arc<UdpSocket>, signalingOverheadBytes: &Arc<AtomicU64>) {
    let payloadSize = protocol::NumberOfChunks / 8;
    let mut message = vec![0u8; protocol::HeaderSize + payloadSize as usize];

    let mut data = vec![0u8; payloadSize as usize];
    data[0..protocol::NumberOfChunks as usize/8].copy_from_slice(chunkBitMap[0..protocol::NumberOfChunks as usize/8].as_ref());

    protocol::CreateMessage(&mut message, protocol::MessageType::CHUNK_BITMAP, nextSeqNum(), peerId, payloadSize, &data);

    for Reverse(peer) in peers {
        match socket.send_to(&*message, peer.addr) {
            _ => {}
        }
        signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
        //println!("Sent ChunkBitMap to peer {}!", peer.id);
    }
}
/* endregion */

const SERVER_ADDR: &str = "127.0.0.1:9000";
fn main() {
    /* region Definitions */
    let serverAddr: SocketAddr = SERVER_ADDR.parse().unwrap();

    let socket = Arc::new(UdpSocket::bind("0.0.0.0:0").unwrap());
    let thread_socket = Arc::clone(&socket);
    let heartbeatThread_socket = Arc::clone(&socket);

    let mut myPeerID: u8 = 0;
    let peers: Arc<Mutex<BinaryHeap<Reverse<Peer>>>> = Arc::new(Mutex::new(BinaryHeap::new()));
    let thread_peers = Arc::clone(&peers);
    let heartbeatThread_peers = Arc::clone(&peers);

    let data = Arc::new(Mutex::new([[0u8; protocol::ChunkSize as usize]; protocol::NumberOfChunks as usize]));
    let thread_data = Arc::clone(&data);

    let chunkBitMap = Arc::new(Mutex::new([0u8; protocol::NumberOfChunks as usize/8]));
    let thread_chunkBitMap = Arc::clone(&chunkBitMap);

    let mut pool_vec: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new((0u8..=(protocol::NumberOfChunks-1) as u8).collect()));
    let thread_pool_vec = Arc::clone(&pool_vec);

    let mut startSignalReceived = Arc::new(AtomicBool::new(false));
    let thread_startSignalReceived = Arc::clone(&startSignalReceived);

    let mut requestingFromServer = Arc::new(AtomicBool::new(false));
    let thread_requestingFromServer = Arc::clone(&requestingFromServer);
    let chunkRequestedFromServer = Arc::new(AtomicU8::new(0));
    let thread_chunkRequestedFromServer = Arc::clone(&chunkRequestedFromServer);

    let timeSinceLastRequest = Arc::new(Mutex::new([(0u8, 0u8, Instant::now() - Duration::from_millis(protocol::Timeout as u64)); protocol::NumberOfChunks as usize]));
    let thread_timeSinceLastRequest = Arc::clone(&timeSinceLastRequest);

    let done = Arc::new(AtomicBool::new(false));
    let thread_done = Arc::clone(&done);
    let heartbeatThread_done = Arc::clone(&done);
    /* endregion */

    /* region Metrics */
    let duplicatesReceived = Arc::new(AtomicU16::new(0));
    let thread_duplicatesReceived = Arc::clone(&duplicatesReceived);

    let chunksUploaded = Arc::new(AtomicU16::new(0));
    let thread_chunksUploaded = Arc::clone(&chunksUploaded);

    let chunksFromServer = Arc::new(AtomicU16::new(0));
    let thread_chunksFromServer = Arc::clone(&chunksFromServer);

    let chunksFromPeers = Arc::new(AtomicU16::new(0));
    let thread_chunksFromPeers = Arc::clone(&chunksFromPeers);

    let signalingOverheadBytes = Arc::new(AtomicU64::new(0));
    let thread_signalingOverheadBytes = Arc::clone(&signalingOverheadBytes);
    let heartbeatThread_signalingOverheadBytes = Arc::clone(&signalingOverheadBytes);

    let chunkDataMessageBytes = Arc::new(AtomicU64::new(0));
    let thread_chunkDataMessageBytes = Arc::clone(&chunkDataMessageBytes);

    let mut requestsSentToPeers: u16 = 0;
    let mut requestsSentToServer: u16 = 0;

    let mut startTime: Arc<Mutex<Instant>> = Arc::new(Mutex::new(Instant::now()));
    let thread_startTime = Arc::clone(&startTime);
    /* endregion */

    /* region Handshake */
    {
        let mut message = vec![0u8; protocol::HeaderSize];
        protocol::CreateMessage(&mut message, protocol::MessageType::HANDSHAKE, nextSeqNum(), 1, 0, &vec![]);
        socket.set_read_timeout(Some(Duration::from_millis(protocol::Timeout as u64))).unwrap();
        match socket.send_to(&*message, serverAddr) {
            _ => {}
        }
        signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
        println!("Sent Handshake!");

        loop {
            let mut buffer = [0; protocol::PacketSize as usize];
            match socket.recv_from(&mut buffer) {
                Ok((size, sender)) => {
                    if size > 0 {
                        if (buffer[0] != protocol::ProtocolID || buffer[1] != protocol::ProtocolVersion) { continue; }

                        let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                        signalingOverheadBytes.fetch_add((protocol::HeaderSize + payloadSize as usize) as u64, Ordering::SeqCst);

                        if buffer[2] == protocol::MessageType::HANDSHAKE_RESPONSE as u8 {
                            println!("Received Handshake Response from {}", sender);
                            myPeerID = buffer[protocol::HeaderSize];
                            println!("Peer ID: {}", myPeerID);
                            break;
                        }
                    }
                }
                Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    match socket.send_to(&*message, serverAddr) {
                        _ => {}
                    }
                    signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
                    //println!("Sent Handshake Again!");
                }
                Err(_) => {
                    //println!("Error");
                }
            }
        }
    }
    /* endregion */

    /* region Listener */
    let myCapturedPeerID = myPeerID;
    let listener = thread::spawn(move || {
        loop {
            let buffer = &mut [0; protocol::PacketSize as usize];
            let mut state: io::Result<(usize, SocketAddr)> = Err(Error::new(ErrorKind::Other, ""));
            {
                state = thread_socket.recv_from(buffer);
            }
            match state {
                Ok((size, sender)) => {
                    if size > 0 {
                        if(buffer[0] != protocol::ProtocolID || buffer[1] != protocol::ProtocolVersion) {continue;}

                        /* region PEER_HEARTBEAT */
                        if buffer[2] == protocol::MessageType::PEER_HEARTBEAT as u8 {
                            let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                            thread_signalingOverheadBytes.fetch_add((protocol::HeaderSize + payloadSize as usize) as u64, Ordering::SeqCst);

                            let peer_id = buffer[4];
                            //println!("Received Heartbeat Message from peer {}!", peer_id);

                            {
                                let mut guard_peers = thread_peers.lock().unwrap();
                                if !guard_peers.iter().any(|Reverse(p)| p.id == peer_id) {
                                    guard_peers.push(Reverse(Peer {
                                        rtt: u32::MAX,
                                        id: peer_id,
                                        addr: sender,
                                        chunkBitMap: [0; protocol::NumberOfChunks as usize / 8],
                                        lastSentHeartbeat: (0, Instant::now() - Duration::from_millis(protocol::Timeout as u64)),
                                        consecutiveTimeouts: 0
                                    }));
                                    println!("Added peer {} to peers list!", peer_id);
                                }
                            }

                            let payloadSize = protocol::NumberOfChunks / 8;
                            let mut message = vec![0u8; protocol::HeaderSize + payloadSize as usize];
                            let mut data = vec![0u8; payloadSize as usize];

                            let guard_chunkBitMap = thread_chunkBitMap.lock().unwrap();
                            data[0..protocol::NumberOfChunks as usize/8].copy_from_slice(guard_chunkBitMap[0..protocol::NumberOfChunks as usize/8].as_ref());

                            protocol::CreateMessage(&mut message, protocol::MessageType::PEER_HEARTBEAT_RESPONSE, buffer[3], myCapturedPeerID, payloadSize, &data);

                            match thread_socket.send_to(&*message, sender) {
                                _ => {}
                            }
                            thread_signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
                            //println!("Sent Heartbeat_Response to peer {}!", peer_id);
                            continue;
                        }
                        /* endregion */

                        /* region PEER_HEARTBEAT_RESPONSE */
                        if buffer[2] == protocol::MessageType::PEER_HEARTBEAT_RESPONSE as u8 {
                            let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                            thread_signalingOverheadBytes.fetch_add((protocol::HeaderSize + payloadSize as usize) as u64, Ordering::SeqCst);

                            let peer_id = buffer[4];
                            let mut guard_peers = thread_peers.lock().unwrap();
                            let mut peer_vec = std::mem::take(&mut *guard_peers).into_vec();
                            if let Some(Reverse(peer)) = peer_vec.iter_mut().find(|Reverse(p)| p.id == peer_id) {
                                peer.consecutiveTimeouts = 0;
                                if(peer.lastSentHeartbeat.0 == buffer[3]) {
                                    peer.rtt = peer.lastSentHeartbeat.1.elapsed().as_micros() as u32;
                                }
                                let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                                peer.chunkBitMap[0..payloadSize as usize].copy_from_slice(buffer[protocol::HeaderSize..protocol::HeaderSize+payloadSize as usize].as_ref());
                                println!("Received Heartbeat_Response from peer {}, RTT = {:.5} ms!", peer_id, peer.rtt as f64 / 1000.0);
                            }
                            *guard_peers = BinaryHeap::from(peer_vec);
                            continue;
                        }
                        /* endregion */

                        /* region CHUNK_REQUEST */
                        if buffer[2] == protocol::MessageType::CHUNK_REQUEST as u8 {
                            let peerID = buffer[4];
                            let chunkNumber = buffer[protocol::HeaderSize];

                            if(!HaveChunk(&thread_chunkBitMap.lock().unwrap(), chunkNumber)) {continue;}
                            let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                            thread_signalingOverheadBytes.fetch_add((protocol::HeaderSize + payloadSize as usize) as u64, Ordering::SeqCst);

                            let mut message = vec![0u8; protocol::HeaderSize + 1 + protocol::ChunkSize];
                            let mut data = thread_data.lock().unwrap()[chunkNumber as usize].to_vec();
                            data.insert(0, chunkNumber);
                            protocol::CreateMessage(&mut message, protocol::MessageType::CHUNK_RESPONSE, buffer[3], myCapturedPeerID, 1 + protocol::ChunkSize as u16, &data);

                            match thread_socket.send_to(&*message, sender) {
                                _ => {}
                            }
                            thread_chunkDataMessageBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
                            //println!("Sent Chunk {} to peer {}!", chunkNumber, buffer[4]);
                            thread_chunksUploaded.fetch_add(1, Ordering::SeqCst);

                            let mut guard_peers = thread_peers.lock().unwrap();
                            let mut peer_vec = std::mem::take(&mut *guard_peers).into_vec();
                            if let Some(Reverse(peer)) = peer_vec.iter_mut().find(|Reverse(p)| p.id == peerID) {
                                peer.consecutiveTimeouts = 0;
                            }
                            *guard_peers = BinaryHeap::from(peer_vec);

                            continue;
                        }
                        /* endregion */

                        /* region CHUNK_RESPONSE */
                        if buffer[2] == protocol::MessageType::CHUNK_RESPONSE as u8 {
                            let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                            thread_chunkDataMessageBytes.fetch_add((protocol::HeaderSize + payloadSize as usize) as u64, Ordering::SeqCst);

                            let responseTime = Instant::now();
                            let peerID = buffer[4];
                            let chunkNumber: u8 = buffer[protocol::HeaderSize];
                            let (expectedID, expectedSeqNum, requestTime) = thread_timeSinceLastRequest.lock().unwrap()[chunkNumber as usize];

                            let guard_chunkBitMap_snapshot =
                            {
                                let mut guard_chunkBitMap = thread_chunkBitMap.lock().unwrap();
                                if (HaveChunk(&*guard_chunkBitMap, chunkNumber)) {
                                    //println!("Ignored duplicate chunk {} from peer {}", chunkNumber, peerID);
                                    if (peerID == 0 && chunkNumber == thread_chunkRequestedFromServer.load(Ordering::SeqCst)) {
                                        thread_requestingFromServer.store(false, Ordering::SeqCst);
                                    }
                                    thread_duplicatesReceived.fetch_add(1, Ordering::SeqCst);
                                    continue;
                                }

                                //println!("Received Chunk {} from peer {}", chunkNumber , peerID);

                                let mut guard_data = thread_data.lock().unwrap();
                                guard_data[chunkNumber as usize][0..ChunkSize as usize].copy_from_slice(buffer[protocol::HeaderSize+1..protocol::HeaderSize + payloadSize as usize].as_ref());

                                guard_chunkBitMap[(chunkNumber / 8) as usize] |= (1 << (chunkNumber % 8));

                                {
                                    let mut guard_pool_vec = thread_pool_vec.lock().unwrap();
                                    if let Some(index) = guard_pool_vec.iter().position(|&x| x == chunkNumber) {
                                        guard_pool_vec.remove(index);
                                    }
                                }

                                if (peerID == 0) {
                                    thread_requestingFromServer.store(false, Ordering::SeqCst);
                                    thread_chunksFromServer.fetch_add(1, Ordering::SeqCst);
                                }
                                else {
                                    thread_chunksFromPeers.fetch_add(1, Ordering::SeqCst);
                                }

                                *guard_chunkBitMap
                            };

                            let total_chunks = thread_chunksFromServer.load(Ordering::SeqCst) + thread_chunksFromPeers.load(Ordering::SeqCst);
                            if total_chunks == (protocol::NumberOfChunks / 2) {
                                println!("REACHED_50_PERCENT (pid={})", std::process::id());
                                if std::env::var_os("KILL_AT_HALF").is_some() {
                                    std::process::exit(1);
                                }
                            }

                            let guard_peers_snapshot = {
                                let mut guard_peers = thread_peers.lock().unwrap();

                                // Update RTT
                                let mut peer_vec = std::mem::take(&mut *guard_peers).into_vec();
                                if let Some(Reverse(peer)) = peer_vec.iter_mut().find(|Reverse(p)| p.id == peerID) {
                                    if(peer.rtt < u32::MAX && peerID == expectedID && buffer[3] == expectedSeqNum) {
                                        peer.rtt = ((1.0 - protocol::alpha) * peer.rtt as f64 + protocol::alpha * Duration::from(responseTime - requestTime).as_micros() as f64) as u32;
                                    }
                                    peer.consecutiveTimeouts = 0;
                                    //println!("Updated RTT of peer {}, new RTT = {:.5} ms!", peerID, peer.rtt as f64 / 1000.0);
                                }
                                *guard_peers = BinaryHeap::from(peer_vec);

                                guard_peers.clone()
                            };

                            AdvertiseChunks(&guard_chunkBitMap_snapshot, &guard_peers_snapshot, myCapturedPeerID, &thread_socket, &thread_signalingOverheadBytes);

                            continue;
                        }
                        /* endregion */

                        /* region CHUNK_BITMAP */
                        if buffer[2] == protocol::MessageType::CHUNK_BITMAP as u8 {
                            let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                            thread_signalingOverheadBytes.fetch_add((protocol::HeaderSize + payloadSize as usize) as u64, Ordering::SeqCst);

                            let peer_id = buffer[4];
                            let mut guard_peers = thread_peers.lock().unwrap();
                            let mut peer_vec = std::mem::take(&mut *guard_peers).into_vec();
                            if let Some(Reverse(peer)) = peer_vec.iter_mut().find(|Reverse(p)| p.id == peer_id) {
                                let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                                peer.chunkBitMap[0..payloadSize as usize].copy_from_slice(buffer[protocol::HeaderSize..protocol::HeaderSize+payloadSize as usize].as_ref());
                                peer.consecutiveTimeouts = 0;
                                //println!("Received ChunkBitMap from peer {}!", peer_id);
                            }
                            *guard_peers = BinaryHeap::from(peer_vec);
                            continue;
                        }
                        /* endregion */

                        /* region START_SIGNAL */
                        if buffer[2] == protocol::MessageType::START_SIGNAL as u8 {
                            let payloadSize = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                            thread_signalingOverheadBytes.fetch_add((protocol::HeaderSize + payloadSize as usize) as u64, Ordering::SeqCst);

                            if(!thread_startSignalReceived.load(Ordering::SeqCst)) {
                                thread_startSignalReceived.store(true, Ordering::SeqCst);
                                let mut guard_startTime = thread_startTime.lock().unwrap();
                                *guard_startTime = Instant::now();
                                println!("Received Start Signal from {}", sender);
                                let payloadLength = ((buffer[5] as u16) << 8) | buffer[6] as u16;
                                let mut guard_peers = thread_peers.lock().unwrap();
                                for i in 0..payloadLength as usize / 7 {
                                    let id = buffer[protocol::HeaderSize + i*7];
                                    if id == myPeerID {
                                        continue;
                                    }
                                    let addr = SocketAddr::new(
                                        IpAddr::V4(Ipv4Addr::new(buffer[protocol::HeaderSize+i*7+1], buffer[protocol::HeaderSize+i*7+2], buffer[protocol::HeaderSize+i*7+3], buffer[protocol::HeaderSize+i*7+4])),
                                        ((buffer[protocol::HeaderSize+i*7+5] as u16) << 8) | buffer[protocol::HeaderSize+i*7+6] as u16
                                    );
                                    guard_peers.push(Reverse(Peer {
                                        rtt: u32::MAX,
                                        id,
                                        addr,
                                        chunkBitMap: [0; protocol::NumberOfChunks as usize/8],
                                        lastSentHeartbeat: (0, Instant::now() - Duration::from_millis(protocol::Timeout as u64)),
                                        consecutiveTimeouts: 0
                                    }));
                                }
                            }

                            let mut message = vec![0u8; protocol::HeaderSize];
                            protocol::CreateMessage(&mut message, protocol::MessageType::START_SIGNAL_RESPONSE, buffer[3], myCapturedPeerID, 0, &vec![]);

                            match thread_socket.send_to(&*message, sender) {
                                _ => {}
                            }
                            thread_signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
                            //println!("Sent Start Signal Acknowledgement!");

                            continue;
                        }
                        /* endregion */

                        /* region FRIS_RESPONSE */
                        if buffer[2] == protocol::MessageType::FRIS_RESPONSE as u8 {
                            if(buffer[4] == 0) {
                                thread_done.store(true, Ordering::SeqCst);
                                //println!("Received Finished Response from server!");
                            }
                            continue;
                        }
                        /* endregion */
                    }
                }
                Err(_) => {
                }
            }
        }
    });
    /* endregion */

    while(!startSignalReceived.load(Ordering::SeqCst)) {thread::sleep(Duration::from_millis(5));}

    /* region Sending/Resending Heartbeats */
    let heartbeatThread = thread::spawn(move || {
        loop {
            if(heartbeatThread_done.load(Ordering::SeqCst)) {break;}
            {
                let mut message = vec![0u8; protocol::HeaderSize];

                let mut guard_peers = heartbeatThread_peers.lock().unwrap();
                let mut peer_vec = std::mem::take(&mut *guard_peers).into_vec();
                let mut i = 0;
                let mut n = peer_vec.len();
                while (i < n) {
                    let Reverse(mut peer) = peer_vec[i];
                    if (peer.rtt != u32::MAX || peer.lastSentHeartbeat.1.elapsed().as_millis() < protocol::Timeout as u128) {
                        i += 1;
                        continue;
                    }
                    if (peer.consecutiveTimeouts == protocol::consecutiveTimeoutsLimit) {
                        peer_vec.remove(i);
                        n -= 1;
                        println!("Peer {} has reached maximum consecutive timeouts and has been dropped!", peer.id);
                        continue;
                    }
                    protocol::CreateMessage(&mut message, protocol::MessageType::PEER_HEARTBEAT, nextSeqNum(), myPeerID, 0, &vec![]);
                    peer.lastSentHeartbeat = (message[3], Instant::now());
                    peer.consecutiveTimeouts += 1;
                    peer_vec[i] = Reverse(peer);
                    match heartbeatThread_socket.send_to(&*message, peer.addr) {
                        _ => {}
                    }
                    heartbeatThread_signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
                    //println!("Sent Heartbeat to peer {}!", peer.id);
                    i += 1;
                }
                *guard_peers = BinaryHeap::from(peer_vec);
            }
            thread::sleep(Duration::from_millis(20));
        }
    });
    /* endregion */

    {
        let mut rng = ChaCha8Rng::seed_from_u64(myPeerID as u64);
        let mut guard_pool_vec = pool_vec.lock().unwrap();
        guard_pool_vec.shuffle(&mut rng);
    }

    /* region Requesting and Receiving Chunks */
    loop {
        let peersSnapshot: Vec<Peer> = {
            let guard_peers = peers.lock().unwrap();
            guard_peers.iter().map(|Reverse(p)| *p).collect()
        };
        let chunkBitMapSnapshot = {
            let guard = chunkBitMap.lock().unwrap();
            *guard
        };
        let timeSinceLastRequestSnapshot = {
            let guard = timeSinceLastRequest.lock().unwrap();
            *guard
        };
        let rarestChunk: (bool, Option<(u8, u8, Peer)>) = GetRarestChunk(&chunkBitMapSnapshot, &peersSnapshot, &timeSinceLastRequestSnapshot);

        /* region Finished */
        if rarestChunk.0 == true {
            /* region Printing Metrics */
            let guard_startTime = startTime.lock().unwrap();
            let timeTaken = guard_startTime.elapsed().as_millis() as u64;

            {
                println!("Data (64x64 grid):");
                let guard_data = data.lock().unwrap();
                for (i, chunk) in guard_data.iter().enumerate() {
                    if (i % 4 == 0) { println!(); }
                    for byte in chunk {
                        print!("{:3} ", byte);
                    }
                }
            }

            println!();

            println!("Finished Getting all chunks!\n\nStats:\nRequests Sent to server: {}\nRequests Sent to peers: {}\nChunks Uploaded: {}\nDuplicates Received: {}\n\
            Chunks received from Server: {}\nChunks received from Peers: {}\nSignaling Overhead: {} bytes\nChunk Data Messages: {} bytes\nTime Spent: {} ms\n",
                     requestsSentToServer, requestsSentToPeers, chunksUploaded.load(Ordering::SeqCst), duplicatesReceived.load(Ordering::SeqCst),
                     chunksFromServer.load(Ordering::SeqCst), chunksFromPeers.load(Ordering::SeqCst), signalingOverheadBytes.load(Ordering::SeqCst), chunkDataMessageBytes.load(Ordering::SeqCst), timeTaken);
            /* endregion */

            /* region Sending FRIS */
            let payloadSize = 40u16; // 2 + 2 + 2 + 2 + 2 + 2 + 8 + 8 + 8 + 4
            let mut message = vec![0u8; protocol::HeaderSize + payloadSize as usize];
            let mut payload = vec![0u8; payloadSize as usize];
            payload[0..2].copy_from_slice(requestsSentToServer.to_be_bytes().as_ref());
            payload[2..4].copy_from_slice(requestsSentToPeers.to_be_bytes().as_ref());
            payload[4..6].copy_from_slice(chunksUploaded.load(Ordering::SeqCst).to_be_bytes().as_ref());
            payload[6..8].copy_from_slice(duplicatesReceived.load(Ordering::SeqCst).to_be_bytes().as_ref());
            payload[8..10].copy_from_slice(chunksFromServer.load(Ordering::SeqCst).to_be_bytes().as_ref());
            payload[10..12].copy_from_slice(chunksFromPeers.load(Ordering::SeqCst).to_be_bytes().as_ref());
            payload[12..20].copy_from_slice(signalingOverheadBytes.load(Ordering::SeqCst).to_be_bytes().as_ref());
            payload[20..28].copy_from_slice(chunkDataMessageBytes.load(Ordering::SeqCst).to_be_bytes().as_ref());
            payload[28..36].copy_from_slice(timeTaken.to_be_bytes().as_ref());

            let mut mean_rtt_per_peer: u32 = 0;
            for peer in &peersSnapshot {
                mean_rtt_per_peer += peer.rtt;
            }
            mean_rtt_per_peer = mean_rtt_per_peer / peersSnapshot.len() as u32;
            payload[36..40].copy_from_slice(mean_rtt_per_peer.to_be_bytes().as_ref());

            protocol::CreateMessage(&mut message, protocol::MessageType::FRIS, nextSeqNum(), myPeerID, payloadSize, &payload);
            /*let mut message = vec![0u8; protocol::HeaderSize];
            protocol::CreateMessage(&mut message, protocol::MessageType::FRIS, nextSeqNum(), myPeerID, 0, &vec![]);*/
            while(!done.load(Ordering::SeqCst)) {
                match socket.send_to(&*message, serverAddr) {
                    _ => {}
                }
                //println!("Sent Finished Signal!");
                thread::sleep(Duration::from_millis(protocol::Timeout as u64));
            }
            /* endregion */

            break;
        }
        /* endregion */

        /* region Request From Server */
        if rarestChunk.1.is_none() {
            if(requestingFromServer.load(Ordering::SeqCst)) {
                if(timeSinceLastRequestSnapshot[chunkRequestedFromServer.load(Ordering::SeqCst) as usize].2.elapsed().as_millis() > protocol::Timeout as u128) {
                    requestingFromServer.store(false, Ordering::SeqCst);
                    continue;
                }
                thread::sleep(Duration::from_millis(5));
                continue;
            }
            let mut chunkNumber: u8 = 0;
            {
                let mut guard_pool_vec = pool_vec.lock().unwrap();
                if guard_pool_vec.is_empty() { continue; }
                chunkNumber = *guard_pool_vec.last().unwrap();
            }

            if timeSinceLastRequestSnapshot[chunkNumber as usize].2.elapsed().as_millis() < protocol::Timeout as u128 {
                continue;
            }

            let mut message = vec![0u8; protocol::HeaderSize + 1];
            protocol::CreateMessage(&mut message, protocol::MessageType::CHUNK_REQUEST, nextSeqNum(), myPeerID, 1, &vec![chunkNumber]);

            match socket.send_to(&*message, SERVER_ADDR) {
                Ok(_) => {
                    signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
                    timeSinceLastRequest.lock().unwrap()[chunkNumber as usize] = (0, message[3], Instant::now());
                    requestingFromServer.store(true, Ordering::SeqCst);
                    chunkRequestedFromServer.store(chunkNumber, Ordering::SeqCst);
                    requestsSentToServer += 1;
                }
                Err(_) => {}
            }
            continue;
        }
        /* endregion */

        /* region Request From other peers */
        let chunk = rarestChunk.1.unwrap();
        let mut message = vec![0u8; protocol::HeaderSize + 1];
        protocol::CreateMessage(&mut message, protocol::MessageType::CHUNK_REQUEST, nextSeqNum(), myPeerID, 1, &vec![chunk.1]);

        if(timeSinceLastRequestSnapshot[chunk.1 as usize].0 != 0) {
            let mut guard_peers = peers.lock().unwrap();
            let mut peer_vec = std::mem::take(&mut *guard_peers).into_vec();
            if let Some(Reverse(peer)) = peer_vec.iter_mut().find(|Reverse(p)| p.id == timeSinceLastRequestSnapshot[chunk.1 as usize].0) {
                peer.rtt = u32::MAX;
                peer.lastSentHeartbeat.1 -= Duration::from_millis(protocol::Timeout as u64);
            }
            *guard_peers = BinaryHeap::from(peer_vec);
        }

        match socket.send_to(&*message, chunk.2.addr) {
            Ok(_) => {
                //println!("Requested Chunk {} from peer {}", chunk.1, chunk.2.id);
                signalingOverheadBytes.fetch_add(message.len() as u64, Ordering::SeqCst);
                requestsSentToPeers += 1;
                timeSinceLastRequest.lock().unwrap()[chunk.1 as usize] = (chunk.2.id, message[3], Instant::now());
            }
            Err(_) => {}
        }
        /* endregion */
    }
    /* endregion */

    listener.join().unwrap();
    heartbeatThread.join().unwrap();
}
