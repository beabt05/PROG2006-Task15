use clap::Parser;
use log::{error, info};
use redis::Commands;
use protocol::{
    Event, Reply, Request, StoredMessage, UserInfo,
    decode_request, encode_reply,
};


#[derive(Parser)]
#[command(name = "broker", about = "Chat broker")]
struct Args {
    #[arg(long, default_value = "tcp://*:5555")]
    rep_addr: String,
    #[arg(long, default_value = "tcp://*:5556")]
    pub_addr: String,
    #[arg(long, default_value = "redis://127.0.0.1:6379/")]
    redis_url: String,
    #[arg(long, default_value_t = 30)]
    presence_ttl: u64,
}


fn key_users() -> &'static str {
    "chat:users"
}

fn key_presence(username: &str) -> String {
    format!("chat:presence:{username}")
}

fn key_room_members(room: &str) -> String {
    format!("chat:room:{room}:members")
}

fn key_user_rooms(username: &str) -> String {
    format!("chat:user:{username}:rooms")
}

fn key_room_history(room: &str) -> String {
    format!("chat:room:{room}:history")
}

const HISTORY_MAX: isize = 100;

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn publish_event(pub_sock: &zmq::Socket, ev: &Event) {
    let frame = ev.encode();
    if let Err(e) = pub_sock.send(frame.as_bytes(), 0) {
        error!("PUB send error: {e}");
    }
}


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

fn main() {
    env_logger::init();
    let args = Args::parse();

    let redis_client = redis::Client::open(args.redis_url.as_str())
        .expect("invalid Redis URL");
    let mut _con = redis_client
        .get_connection()
        .expect("cannot connect to Redis");
}