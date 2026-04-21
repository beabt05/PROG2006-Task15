use std::time::{SystemTime, UNIX_EPOCH};

use clap::Parser;
use log::{error, info, warn};
use protocol::{
    Event, Reply, Request, StoredMessage, UserInfo,
    decode_request, encode_reply,
};
use redis::Commands;

// Command-line arguments

#[derive(Parser)]
#[command(name = "broker", about = "Chat broker")]
struct Args {
    /// Address for the REP socket (clients send requests here)
    #[arg(long, default_value = "tcp://*:5555")]
    rep_addr: String,

    /// Address for the PUB socket (events are sent here)
    #[arg(long, default_value = "tcp://*:5556")]
    pub_addr: String,

    /// Redis connection URL
    #[arg(long, default_value = "redis://127.0.0.1:6379/")]
    redis_url: String,

    /// Number of seconds without a ping before a user is treated as offline
    #[arg(long, default_value_t = 30)]
    presence_ttl: u64,
}

// Redis key helper functions

fn key_users() -> &'static str {
    "chat:users" // stores usernames and last_seen timestamps
}

fn key_presence(username: &str) -> String {
    format!("chat:presence:{username}") // stores whether a user is still active
}

fn key_room_members(room: &str) -> String {
    format!("chat:room:{room}:members") // stores the users in a room
}

fn key_user_rooms(username: &str) -> String {
    format!("chat:user:{username}:rooms") // stores the rooms a user has joined
}

fn key_room_history(room: &str) -> String {
    format!("chat:room:{room}:history") // stores recent room messages
}

const HISTORY_MAX: isize = 100;

// Helper functions

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn publish_event(pub_sock: &zmq::Socket, ev: &Event) {
    let frame = ev.encode();
    if let Err(e) = pub_sock.send(frame.as_bytes(), 0) {
        error!("PUB send error: {e}");
    }
}

// Functions for handling each request type

fn handle_register(con: &mut redis::Connection, username: &str) -> Reply {
    let exists: bool = con.hexists(key_users(), username).unwrap_or(false);
    if exists {
        return Reply::err(format!("username '{username}' already taken"));
    }
    let ts = now_secs();
    let _: () = con
        .hset(key_users(), username, ts)
        .unwrap_or_else(|e| { error!("redis hset: {e}"); });
    info!("registered user '{username}'");
    Reply::Ok
}

fn handle_join(
    con: &mut redis::Connection,
    pub_sock: &zmq::Socket,
    username: &str,
    room: &str,
    presence_ttl: u64,
) -> Reply {
    if !con.hexists::<_, _, bool>(key_users(), username).unwrap_or(false) {
        return Reply::err("unknown user — register first");
    }
    let _: () = con
        .set_ex(key_presence(username), "1", presence_ttl)
        .unwrap_or_else(|e| { error!("redis set_ex: {e}"); });

    let _: () = con
        .sadd(key_room_members(room), username)
        .unwrap_or_else(|e| { error!("redis sadd members: {e}"); });
    let _: () = con
        .sadd(key_user_rooms(username), room)
        .unwrap_or_else(|e| { error!("redis sadd rooms: {e}"); });

    publish_event(
        pub_sock,
        &Event::Joined {
            room: room.to_owned(),
            username: username.to_owned(),
        },
    );
    info!("'{username}' joined '{room}'");
    Reply::Ok
}

fn handle_leave(
    con: &mut redis::Connection,
    pub_sock: &zmq::Socket,
    username: &str,
    room: &str,
) -> Reply {
    let _: () = con
        .srem(key_room_members(room), username)
        .unwrap_or_else(|e| { error!("redis srem: {e}"); });
    let _: () = con
        .srem(key_user_rooms(username), room)
        .unwrap_or_else(|e| { error!("redis srem: {e}"); });
    publish_event(
        pub_sock,
        &Event::Left {
            room: room.to_owned(),
            username: username.to_owned(),
        },
    );
    info!("'{username}' left '{room}'");
    Reply::Ok
}

fn handle_post(
    con: &mut redis::Connection,
    pub_sock: &zmq::Socket,
    username: &str,
    room: &str,
    text: &str,
    presence_ttl: u64,
) -> Reply {
    let member: bool = con
        .sismember(key_room_members(room), username)
        .unwrap_or(false);
    if !member {
        return Reply::err(format!("'{username}' is not a member of '{room}'"));
    }
    let ts = now_secs();
    let _: () = con
        .set_ex(key_presence(username), "1", presence_ttl)
        .unwrap_or_else(|e| { error!("redis set_ex: {e}"); });
    let _: () = con
        .hset(key_users(), username, ts)
        .unwrap_or_else(|e| { error!("redis hset: {e}"); });

    let msg = StoredMessage {
        username: username.to_owned(),
        text: text.to_owned(),
        ts,
    };
    let encoded = serde_json::to_string(&msg).unwrap();
    let _: () = con
        .rpush(key_room_history(room), &encoded)
        .unwrap_or_else(|e| { error!("redis rpush: {e}"); });
    let _: () = con
        .ltrim(key_room_history(room), -HISTORY_MAX, -1)
        .unwrap_or_else(|e| { error!("redis ltrim: {e}"); });

    publish_event(
        pub_sock,
        &Event::Message {
            room: room.to_owned(),
            username: username.to_owned(),
            text: text.to_owned(),
            ts,
        },
    );
    Reply::Ok
}

fn handle_list_users(con: &mut redis::Connection) -> Reply {
    let all: std::collections::HashMap<String, u64> =
        con.hgetall(key_users()).unwrap_or_default();
    let users: Vec<UserInfo> = all
        .into_iter()
        .map(|(username, last_seen)| UserInfo { username, last_seen })
        .collect();
    Reply::OkUsers { users }
}

fn handle_list_rooms(con: &mut redis::Connection, username: &str) -> Reply {
    let rooms: Vec<String> = con
        .smembers(key_user_rooms(username))
        .unwrap_or_default();
    Reply::OkRooms { rooms }
}

fn handle_history(con: &mut redis::Connection, room: &str, limit: u32) -> Reply {
    let cap = (limit as isize).min(HISTORY_MAX);
    let raw: Vec<String> = con
        .lrange(key_room_history(room), -cap, -1)
        .unwrap_or_default();
    let messages: Vec<StoredMessage> = raw
        .iter()
        .filter_map(|s| serde_json::from_str(s).ok())
        .collect();
    Reply::OkHistory { messages }
}

fn handle_ping(
    con: &mut redis::Connection,
    username: &str,
    presence_ttl: u64,
) -> Reply {
    let ts = now_secs();
    let _: () = con
        .hset(key_users(), username, ts)
        .unwrap_or_else(|e| { error!("redis hset: {e}"); });
    let _: () = con
        .set_ex(key_presence(username), "1", presence_ttl)
        .unwrap_or_else(|e| { error!("redis set_ex: {e}"); });
    Reply::Ok
}

// Remove users whose presence has expired

fn sweep_presence(
    con: &mut redis::Connection,
    pub_sock: &zmq::Socket,
) {
    let all: std::collections::HashMap<String, u64> =
        con.hgetall(key_users()).unwrap_or_default();

    for username in all.keys() {
        let alive: bool = con
            .exists(key_presence(username))
            .unwrap_or(false);
        if !alive {
            let rooms: Vec<String> = con
                .smembers(key_user_rooms(username))
                .unwrap_or_default();
            for room in &rooms {
                let _: () = con
                    .srem(key_room_members(room), username.as_str())
                    .unwrap_or_else(|e| { error!("evict srem: {e}"); });
                publish_event(
                    pub_sock,
                    &Event::Evicted {
                        room: room.clone(),
                        username: username.clone(),
                    },
                );
                warn!("evicted '{username}' from '{room}' (presence expired)");
            }
            if !rooms.is_empty() {
                let _: () = con
                    .del(key_user_rooms(username))
                    .unwrap_or_else(|e| { error!("evict del: {e}"); });
            }
        }
    }
}

// Main program loop

fn main() {
    env_logger::init();
    let args = Args::parse();

    let redis_client = redis::Client::open(args.redis_url.as_str())
        .expect("invalid Redis URL");
    let mut con = redis_client
        .get_connection()
        .expect("cannot connect to Redis");

    let ctx = zmq::Context::new();

    let rep = ctx.socket(zmq::REP).expect("REP socket");
    rep.bind(&args.rep_addr)
        .unwrap_or_else(|e| panic!("REP bind {}: {e}", args.rep_addr));

    let pub_sock = ctx.socket(zmq::PUB).expect("PUB socket");
    pub_sock
        .bind(&args.pub_addr)
        .unwrap_or_else(|e| panic!("PUB bind {}: {e}", args.pub_addr));

    info!(
        "broker listening: REP={} PUB={}",
        args.rep_addr, args.pub_addr
    );

    let items = &mut [rep.as_poll_item(zmq::POLLIN)];
    let sweep_interval_secs: u64 = 5;
    let mut last_sweep = now_secs();

    loop {
        zmq::poll(items, (sweep_interval_secs * 1000) as i64)
            .unwrap_or(0);

        if now_secs() - last_sweep >= sweep_interval_secs {
            sweep_presence(&mut con, &pub_sock);
            last_sweep = now_secs();
        }

        if items[0].is_readable() {
            let msg = match rep.recv_string(0) {
                Ok(Ok(s)) => s,
                Ok(Err(_)) => {
                    error!("non-UTF8 frame received");
                    let _ = rep.send(encode_reply(&Reply::err("non-UTF8 frame")).as_bytes(), 0);
                    continue;
                }
                Err(e) => {
                    error!("recv error: {e}");
                    continue;
                }
            };

            let req = match decode_request(&msg) {
                Ok(r) => r,
                Err(e) => {
                    let reply = Reply::err(format!("bad request: {e}"));
                    let _ = rep.send(encode_reply(&reply).as_bytes(), 0);
                    continue;
                }
            };

            let reply = match req {
                Request::Register { ref username } => {
                    handle_register(&mut con, username)
                }
                Request::Join {
                    ref username,
                    ref room,
                } => handle_join(
                    &mut con,
                    &pub_sock,
                    username,
                    room,
                    args.presence_ttl,
                ),
                Request::Leave {
                    ref username,
                    ref room,
                } => handle_leave(&mut con, &pub_sock, username, room),
                Request::Post {
                    ref username,
                    ref room,
                    ref text,
                } => handle_post(
                    &mut con,
                    &pub_sock,
                    username,
                    room,
                    text,
                    args.presence_ttl,
                ),
                Request::ListUsers {} => handle_list_users(&mut con),
                Request::ListRooms { ref username } => {
                    handle_list_rooms(&mut con, username)
                }
                Request::History { ref room, limit } => {
                    handle_history(&mut con, room, limit)
                }
                Request::Ping { ref username } => {
                    handle_ping(&mut con, username, args.presence_ttl)
                }
            };

            let _ = rep.send(encode_reply(&reply).as_bytes(), 0);
        }
    }
}