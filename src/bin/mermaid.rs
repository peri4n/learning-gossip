use tokio::sync::broadcast;

#[derive(Debug, Clone)]
struct Message {
    from: u32,
    to: u32,
    known_hosts: Vec<u32>,
}

#[tokio::main]
async fn main() {
    let num_hosts = std::env::args()
        .nth(1)
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(5);

    // Mermaid header
    println!("sequenceDiagram");
    println!("autonumber");
    for h in 0..num_hosts {
        println!("participant H{}", h);
    }

    let (tx, _) = broadcast::channel::<Message>(100000);

    let mut handles = Vec::new();
    for i in 0..num_hosts {
        let mut node_listener = tx.clone().subscribe();
        let node_sender = tx.clone();
        let handle = tokio::spawn(async move {
            let mut known_hosts = vec![i];

            if i != 0 {
                println!("H{}->>H0: known={:?}", i, known_hosts);
                let _ = node_sender.send(Message {
                    from: i,
                    to: 0,
                    known_hosts: known_hosts.clone(),
                });
            }

            while let Ok(msg) = node_listener.recv().await {
                if msg.to != i {
                    continue;
                }
                for host in &msg.known_hosts {
                    if !known_hosts.contains(host) {
                        known_hosts.push(*host);
                        println!(
                            "H{}->>H{}: known={:?}",
                            i,
                            host,
                            known_hosts
                        );
                        let _ = node_sender.send(Message {
                            from: i,
                            to: *host,
                            known_hosts: known_hosts.clone(),
                        });
                    }
                }

                if known_hosts.len() == num_hosts as usize {
                    break;
                }
            }
        });
        handles.push(handle);
    }

    for h in handles {
        let _ = h.await;
    }
}
