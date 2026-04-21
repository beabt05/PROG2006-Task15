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

#[test]
fn test_register_duplicate() {
    let b = Broker::spawn(2);
    let ctx = zmq::Context::new();
    let req = make_req(&ctx, &b.rep_addr);

    send_recv(&req, &Request::Register { username: "bob".into() });
    let reply = send_recv(&req, &Request::Register { username: "bob".into() });
    assert!(matches!(reply, Reply::Err { .. }), "expected Err for duplicate");
}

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