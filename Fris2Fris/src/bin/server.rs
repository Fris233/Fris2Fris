use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use ratelimit::Ratelimiter;
use rand::{SeedableRng};
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::Rng;
use Fris2Fris::protocol;

struct Peer {
    id: u8,
    addr: [u8; 6],
    started: bool,
    finished: bool,
    lastSentStartSignal: Instant
}

static SEQ_NUM: AtomicU8 = AtomicU8::new(0);

/* region Helper Functions */
fn nextSeqNum() -> u8 {
    SEQ_NUM.fetch_add(1, Ordering::SeqCst)
}

fn generatePseudorandomChunks(chunks:& mut [[u8; protocol::ChunkSize]; protocol::NumberOfChunks as usize]){
    for i in 0..protocol::NumberOfChunks {
        let mut rng = ChaCha8Rng::seed_from_u64(233*i as u64);
        rng.fill_bytes(&mut chunks[i as usize]);
    }
}

fn socket_to_bytes(addr: SocketAddr) -> Option<[u8; 6]> {
    match addr {
        SocketAddr::V4(v4) => {
            let ip = v4.ip().octets();
            let port = v4.port().to_be_bytes();
            Some([ip[0], ip[1], ip[2], ip[3], port[0], port[1]])
        }
        SocketAddr::V6(_) => None,
    }
}

fn AwaitRateLimit(rateLimiter: &Ratelimiter, messageSize: u64) {
    while let Err(err) = rateLimiter.try_wait_n(messageSize) {
        if let ratelimit::TryWaitError::Insufficient(negative_duration) = err {
            thread::sleep(negative_duration);
        }
    }
}
/* endregion */

fn main() {

    /* region Data Generation */
    let chunks = & mut [[0; protocol::ChunkSize]; protocol::NumberOfChunks as usize];
    generatePseudorandomChunks(chunks);

    println!("Data (64x64 grid):");
    for (i, chunk) in chunks.iter().enumerate() {
        if(i % 4 == 0) {println!();}
        for byte in chunk {
            print!("{:3} ", byte);
        }
    }
    println!();
    /* endregion */

    /* region Declarations */
    let rateLimiter = Arc::new(Ratelimiter::builder(6250).build().unwrap());
    let thread_rateLimiter = Arc::clone(&rateLimiter);


    let mut numberOfChunksSent: u16 = 0;

    let mut started = Arc::new(AtomicBool::new(false));
    let thread_started = Arc::clone(&started);

    let mut peers: Arc<Mutex<Vec<Peer>>> = Arc::new(Mutex::new(Vec::new())); //TODO: Handle peers disconnecting (maybe?)
    let thread_peers = Arc::clone(&peers);

    let mut currPeerID: u8 = 0;
    let mut seqNum: u8 = 0;

    let listener = Arc::new(UdpSocket::bind("127.0.0.1:9000").unwrap());
    let thread_listener = Arc::clone(&listener);

    println!("Listening on {}", listener.local_addr().unwrap());
    /* endregion */

    /* region Start Signal Thread */
    let startSignalThread = thread::spawn(move || {
        while(!thread_started.load(Ordering::SeqCst)) {thread::sleep(Duration::from_millis(5));}
        loop {
            {
                let mut guard_peers = thread_peers.lock().unwrap();
                let peerCount = guard_peers.len();
                for i in 0..peerCount {
                    if (guard_peers[i].started || guard_peers[i].lastSentStartSignal.elapsed().as_millis() < protocol::Timeout as u128) { continue; }

                    let payloadSize: u16 = peerCount as u16 * 7;

                    let mut message = vec![0; protocol::HeaderSize + payloadSize as usize];
                    let mut data = vec![0; payloadSize as usize];
                    for i in 0..peerCount {
                        data[i * 7] = guard_peers[i].id;
                        data[i * 7 + 1..i * 7 + 7].copy_from_slice(guard_peers[i].addr[0..6].as_ref());
                    }

                    protocol::CreateMessage(&mut message, protocol::MessageType::START_SIGNAL, nextSeqNum(), 0, payloadSize, &data);

                    AwaitRateLimit(&thread_rateLimiter, message.len() as u64);

                    thread_listener.send_to(&*message, SocketAddr::new(IpAddr::V4(Ipv4Addr::new(guard_peers[i].addr[0], guard_peers[i].addr[1], guard_peers[i].addr[2], guard_peers[i].addr[3])),
                                                                       ((guard_peers[i].addr[4] as u16) << 8) | guard_peers[i].addr[5] as u16)).unwrap();
                    guard_peers[i].lastSentStartSignal = Instant::now();
                    //println!("Sent Start Signal to peer {}!", guard_peers[i].id);
                }
            }
            thread::sleep(Duration::from_millis(5));
        }
    });
    /* endregion */

    loop {
        let mut buffer = [0; protocol::PacketSize];
        let (size, sender) = listener.recv_from(&mut buffer).unwrap();
        if size > 0 {
            if(buffer[0] != protocol::ProtocolID || buffer[1] != protocol::ProtocolVersion) {continue;}

            /* region HANDSHAKE */
            if buffer[2] == protocol::MessageType::HANDSHAKE as u8 {
                let mut peerID: u8 = 0;
                {
                    let mut guard_peers = peers.lock().unwrap();

                    let senderAddr = socket_to_bytes(sender).unwrap();
                    for peer in guard_peers.iter() {
                        if peer.addr == senderAddr {
                            peerID = peer.id;
                            break;
                        }
                    }

                    if peerID == 0 {
                        currPeerID += 1;
                        peerID = currPeerID;
                        guard_peers.push(Peer {id: peerID, addr: senderAddr, started: false, finished: false, lastSentStartSignal: Instant::now() - Duration::from_millis(protocol::Timeout as u64)});

                        if (peerID == 4) {
                            started.store(true, Ordering::SeqCst);
                        }
                    }
                }

                let mut message = vec![0u8; protocol::HeaderSize + 1];
                protocol::CreateMessage(&mut message, protocol::MessageType::HANDSHAKE_RESPONSE, buffer[3], 0, 1, &vec![peerID]);

                AwaitRateLimit(&rateLimiter, message.len() as u64);

                listener.send_to(&*message, sender).unwrap();
                //println!("Sent Handshake response to peer {}!", peerID);

                continue;
            }
            /* endregion */

            /* region CHUNK_REQUEST */
            if buffer[2] == protocol::MessageType::CHUNK_REQUEST as u8 {
                let selectedChunk = buffer[protocol::HeaderSize];
                
                let mut message = vec![0; protocol::HeaderSize + 1 + protocol::ChunkSize];
                let mut data = chunks[selectedChunk as usize].to_vec();
                data.insert(0, selectedChunk);
                protocol::CreateMessage(&mut message, protocol::MessageType::CHUNK_RESPONSE, buffer[3], 0, 1 + protocol::ChunkSize as u16, &data);

                AwaitRateLimit(&rateLimiter, message.len() as u64);

                listener.send_to(&*message, sender).unwrap();
                numberOfChunksSent += 1;
                println!("Sent Chunk {} to peer {}! Server has now sent a total of {} chunks", selectedChunk, buffer[4], numberOfChunksSent);
            }
            /* endregion */

            /* region START_SIGNAL_RESPONSE */
            if buffer[2] == protocol::MessageType::START_SIGNAL_RESPONSE as u8 {
                let peerID = buffer[4];
                let mut guard_peers = peers.lock().unwrap();
                for peer in guard_peers.iter_mut() {
                    if peer.id == peerID {
                        peer.started = true;
                        break;
                    }
                }
                //println!("Received Start Signal Response from peer {}!", peerID);

                continue;
            }
            /* endregion */

            /* region FINISHED */
            if buffer[2] == protocol::MessageType::FRIS as u8 {
                let peerID = buffer[4];
                let buffer = &buffer[protocol::HeaderSize..];
                let mut guard_peers = peers.lock().unwrap();
                for peer in guard_peers.iter_mut() {
                    if peer.id == peerID {
                        if(!peer.finished) {
                            peer.finished = true;
                            println!("\nPeer {} finished!\n", peerID);
                            /*println!("\nPeer {} finished!\n\nStats:\nRequests Sent to server: {}\nRequests Sent to peers: {}\nChunks Uploaded: {}\nDuplicates Received: {}\n\
                                        Chunks received from Server: {}\nChunks received from Peers: {}\nSignaling Overhead: {} bytes\nChunk Data Messages: {} bytes\nTime Spent: {} ms\n", peerID,
                                     u16::from_be_bytes(buffer[0..2].try_into().unwrap()), u16::from_be_bytes(buffer[2..4].try_into().unwrap()), u16::from_be_bytes(buffer[4..6].try_into().unwrap()), u16::from_be_bytes(buffer[6..8].try_into().unwrap()),
                                     u16::from_be_bytes(buffer[8..10].try_into().unwrap()), u16::from_be_bytes(buffer[10..12].try_into().unwrap()), u64::from_be_bytes(buffer[12..20].try_into().unwrap()), u64::from_be_bytes(buffer[20..28].try_into().unwrap()), u64::from_be_bytes(buffer[28..36].try_into().unwrap()));*/
                        }
                        let mut message = vec![0; protocol::HeaderSize];
                        protocol::CreateMessage(&mut message, protocol::MessageType::FRIS_RESPONSE, buffer[3], 0, 0, &vec![]);

                        AwaitRateLimit(&rateLimiter, message.len() as u64);

                        listener.send_to(&*message, sender).unwrap();
                        //println!("Sent Finished Response to peer {}!", peerID);
                        break;
                    }
                }

                continue;
            }
            /* endregion */
        }
    }
}
