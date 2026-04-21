use clap::Parser;
use log::error;
use redis::Commands;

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

fn main() {
    env_logger::init();
    let args = Args::parse();

    let redis_client = redis::Client::open(args.redis_url.as_str())
        .expect("invalid Redis URL");
    let mut _con = redis_client
        .get_connection()
        .expect("cannot connect to Redis");
}