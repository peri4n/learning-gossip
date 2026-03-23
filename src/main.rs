use tokio::sync::broadcast;
use std::collections::HashSet;

const NUM_HOSTS: u32 = 100;

/// Request and response message for a simple gossip protocol
#[derive(Debug, Clone)]
struct Message {
    /// Unique identifier of the sender
    from: u32,

    /// Unique identifier of the intended receiver
    to: u32,

    /// Set of hosts known to the sender
    known_hosts: HashSet<u32>,
}

// async tokio
#[tokio::main]
async fn main() {
    // get number of hosts from command line argument
    let num_hosts = std::env::args()
        .nth(1)
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(NUM_HOSTS);

    // This channel serves as a simple message bus for all hosts. Each host will subscribe to this channel and filter messages intended for itself.
    let (tx, _) = broadcast::channel::<Message>(100000);

    let mut handles = Vec::new();
    for i in 0..num_hosts {
        let mut node_listener = tx.clone().subscribe();
        let node_sender = tx.clone();
        let handle = tokio::spawn(async move {
            let mut known_hosts: HashSet<u32> = [i].into_iter().collect();

            // At the start, each task makes itself known to host 0
            if i != 0 {
                let _ = node_sender.send(Message {
                    from: i,
                    to: 0,
                    known_hosts: known_hosts.clone(),
                });
            }

            // Afterwards, each host listens to new messages.
            while let Ok(msg) = node_listener.recv().await {
                // Only process messages that are intended for this host
                if msg.to != i {
                    continue;
                }
                println!(
                    "Host {} -> {}: {:?}",
                    i, msg.from, msg.known_hosts
                );
                for host in &msg.known_hosts {
                    if !known_hosts.contains(host) {
                        known_hosts.insert(*host);
                        // send a set of known hosts to the newly discovered host
                        node_sender
                            .send(Message {
                                from: i,
                                to: *host,
                                known_hosts: known_hosts.clone(),
                            })
                            .unwrap();
                    }
                }

                if known_hosts.len() == num_hosts as usize {
                    println!("Host {} is done", i);
                    break;
                }
            }
        });
        handles.push(handle);
    }

    for h in handles {
        h.await.unwrap();
    }
}
