use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::Duration;

use protocol::{Reply, Request, decode_reply, encode_request};

static NEXT_PORT: AtomicU16 = AtomicU16::new(15100);

fn alloc_ports() -> (u16, u16) {
    let base = NEXT_PORT.fetch_add(2, Ordering::SeqCst);
    (base, base + 1)
}

struct Broker {
    child: Child,
    rep_addr: String,
    pub_addr: String,
}

impl Broker {
    fn spawn(db_index: u8) -> Self {
        let (rep_port, pub_port) = alloc_ports();
        let rep_addr = format!("tcp://127.0.0.1:{rep_port}");
        let pub_addr = format!("tcp://127.0.0.1:{pub_port}");
        let redis_url = format!("redis://127.0.0.1:6379/{db_index}");

        let flush_client = redis::Client::open(redis_url.as_str()).unwrap();
        let mut flush_con = flush_client.get_connection().unwrap();
        let _: () = redis::cmd("FLUSHDB").query(&mut flush_con).unwrap();

        let binary = env!("CARGO_BIN_EXE_broker");
        let child = Command::new(binary)
            .arg("--rep-addr")
            .arg(format!("tcp://*:{rep_port}"))
            .arg("--pub-addr")
            .arg(format!("tcp://*:{pub_port}"))
            .arg("--redis-url")
            .arg(&redis_url)
            .arg("--presence-ttl")
            .arg("3")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("failed to spawn broker binary");

        thread::sleep(Duration::from_millis(300));

        Self {
            child,
            rep_addr,
            pub_addr,
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn make_req(ctx: &zmq::Context, addr: &str) -> zmq::Socket {
    let s = ctx.socket(zmq::REQ).unwrap();
    s.connect(addr).unwrap();
    s
}

fn make_sub(ctx: &zmq::Context, addr: &str, topics: &[&str]) -> zmq::Socket {
    let s = ctx.socket(zmq::SUB).unwrap();
    s.connect(addr).unwrap();
    for t in topics {
        s.set_subscribe(t.as_bytes()).unwrap();
    }
    thread::sleep(Duration::from_millis(100));
    s
}

fn send_recv(sock: &zmq::Socket, req: &Request) -> Reply {
    sock.send(encode_request(req).as_bytes(), 0).unwrap();
    let items = &mut [sock.as_poll_item(zmq::POLLIN)];
    zmq::poll(items, 3000).unwrap();
    assert!(items[0].is_readable(), "broker did not reply");
    let raw = sock.recv_string(0).unwrap().unwrap();
    decode_reply(&raw).unwrap()
}

// Register a user and expect Ok
#[test]
fn test_register() {
    let b = Broker::spawn(1);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    let reply = send_recv(
        &req,
        &Request::Register {
            username: "alice".into(),
        },
    );
    assert!(reply.is_ok(), "expected Ok, got {reply:?}");
}

// Registering the same username twice should fail
#[test]
fn test_register_duplicate() {
    let b = Broker::spawn(2);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    send_recv(&req, &Request::Register { username: "bob".into() });
    let reply = send_recv(&req, &Request::Register { username: "bob".into() });
    assert!(matches!(reply, Reply::Err { .. }), "expected Err for duplicate");
}

// Join a room, post a message, verify it appears in history
#[test]
fn test_join_post_history() {
    let b = Broker::spawn(3);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    send_recv(&req, &Request::Register { username: "carol".into() });
    let join = send_recv(
        &req,
        &Request::Join {
            username: "carol".into(),
            room: "general".into(),
        },
    );
    assert!(join.is_ok());

    let post = send_recv(
        &req,
        &Request::Post {
            username: "carol".into(),
            room: "general".into(),
            text: "hello world".into(),
        },
    );
    assert!(post.is_ok());

    let hist = send_recv(
        &req,
        &Request::History {
            room: "general".into(),
            limit: 10,
        },
    );
    match hist {
        Reply::OkHistory { messages } => {
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].username, "carol");
            assert_eq!(messages[0].text, "hello world");
        }
        other => panic!("expected OkHistory, got {other:?}"),
    }
}


// Alice posts, bob receives via PUB/SUB
#[test]
fn test_post_received_by_subscriber() {
    let b = Broker::spawn(4);
    let ctx = zmq::Context::new();
    let alice_req = make_req(&ctx, &b.rep_addr);
    let bob_req = make_req(&ctx, &b.rep_addr);

    send_recv(&alice_req, &Request::Register { username: "alice".into() });
    send_recv(&bob_req, &Request::Register { username: "bob".into() });

    send_recv(
        &alice_req,
        &Request::Join {
            username: "alice".into(),
            room: "chat".into(),
        },
    );
    send_recv(
        &bob_req,
        &Request::Join {
            username: "bob".into(),
            room: "chat".into(),
        },
    );

    let bob_sub = make_sub(&ctx, &b.pub_addr, &["chat"]);

    send_recv(
        &alice_req,
        &Request::Post {
            username: "alice".into(),
            room: "chat".into(),
            text: "hey bob".into(),
        },
    );

    let items = &mut [bob_sub.as_poll_item(zmq::POLLIN)];
    zmq::poll(items, 2000).unwrap();
    assert!(items[0].is_readable(), "bob did not receive event");
    let raw = bob_sub.recv_string(0).unwrap().unwrap();
    let ev = protocol::Event::decode(&raw).expect("unparseable event");
    match ev {
        protocol::Event::Message { username, text, .. } => {
            assert_eq!(username, "alice");
            assert_eq!(text, "hey bob");
        }
        other => panic!("expected Message event, got {other:?}"),
    }
}


// Posting to a room the user has not joined should fail
#[test]
fn test_post_not_member() {
    let b = Broker::spawn(5);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    send_recv(&req, &Request::Register { username: "dave".into() });
    let reply = send_recv(
        &req,
        &Request::Post {
            username: "dave".into(),
            room: "secret".into(),
            text: "I shouldn't be here".into(),
        },
    );
    assert!(matches!(reply, Reply::Err { .. }));
}


// History limit is respected — only last n messages returned
#[test]
fn test_history_limit() {
    let b = Broker::spawn(6);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    send_recv(&req, &Request::Register { username: "eve".into() });
    send_recv(
        &req,
        &Request::Join {
            username: "eve".into(),
            room: "log".into(),
        },
    );

    for i in 0..10 {
        send_recv(
            &req,
            &Request::Post {
                username: "eve".into(),
                room: "log".into(),
                text: format!("msg {i}"),
            },
        );
    }

    let hist = send_recv(
        &req,
        &Request::History {
            room: "log".into(),
            limit: 5,
        },
    );
    match hist {
        Reply::OkHistory { messages } => {
            assert_eq!(messages.len(), 5);
            assert_eq!(messages[4].text, "msg 9");
        }
        other => panic!("expected OkHistory, got {other:?}"),
    }
}


// A new joiner can fetch history posted before they joined
#[test]
fn test_history_for_new_joiner() {
    let b = Broker::spawn(7);
    let ctx = zmq::Context::new();
    let req1 = make_req(&ctx, &b.rep_addr);
    let req2 = make_req(&ctx, &b.rep_addr);

    send_recv(&req1, &Request::Register { username: "iris".into() });
    send_recv(
        &req1,
        &Request::Join {
            username: "iris".into(),
            room: "news".into(),
        },
    );
    send_recv(
        &req1,
        &Request::Post {
            username: "iris".into(),
            room: "news".into(),
            text: "breaking news".into(),
        },
    );

    send_recv(&req2, &Request::Register { username: "jack".into() });
    send_recv(
        &req2,
        &Request::Join {
            username: "jack".into(),
            room: "news".into(),
        },
    );

    let hist = send_recv(
        &req2,
        &Request::History {
            room: "news".into(),
            limit: 10,
        },
    );
    match hist {
        Reply::OkHistory { messages } => {
            assert!(!messages.is_empty(), "jack should see history");
            assert_eq!(messages[0].text, "breaking news");
        }
        other => panic!("{other:?}"),
    }
}


// ListUsers returns all registered users
#[test]
fn test_list_users() {
    let b = Broker::spawn(8);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    send_recv(&req, &Request::Register { username: "grace".into() });
    send_recv(&req, &Request::Register { username: "henry".into() });

    let reply = send_recv(&req, &Request::ListUsers {});
    match reply {
        Reply::OkUsers { users } => {
            let names: Vec<_> = users.iter().map(|u| u.username.as_str()).collect();
            assert!(names.contains(&"grace"));
            assert!(names.contains(&"henry"));
        }
        other => panic!("expected OkUsers, got {other:?}"),
    }
}


// User is evicted after presence TTL expires
#[test]
fn test_presence_expiry() {
    let b = Broker::spawn(9);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    send_recv(&req, &Request::Register { username: "frank".into() });
    send_recv(
        &req,
        &Request::Join {
            username: "frank".into(),
            room: "lobby".into(),
        },
    );

    let sub = make_sub(&ctx, &b.pub_addr, &["lobby"]);

    thread::sleep(Duration::from_secs(10));

    let mut saw_evicted = false;
    for _ in 0..20 {
        let items = &mut [sub.as_poll_item(zmq::POLLIN)];
        zmq::poll(items, 500).unwrap();
        if !items[0].is_readable() {
            continue;
        }
        let raw = sub.recv_string(0).unwrap().unwrap();
        if let Some(ev) = protocol::Event::decode(&raw) {
            if matches!(ev, protocol::Event::Evicted { ref username, .. } if username == "frank") {
                saw_evicted = true;
                break;
            }
        }
    }
    assert!(saw_evicted, "did not receive Evicted event for frank");
}