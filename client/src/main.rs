use clap::Parser;
use log::error;
use protocol::{Reply, Request, decode_reply, encode_request};

#[derive(Parser)]
#[command(name = "client", about = "Chat client")]
struct Args {
    #[arg(long)]
    username: String,
    #[arg(long, default_value = "tcp://127.0.0.1:5555")]
    rep_addr: String,
    #[arg(long, default_value = "tcp://127.0.0.1:5556")]
    pub_addr: String,
    #[arg(long, default_value_t = 10)]
    ping_interval: u64,
}

struct Conn {
    socket: zmq::Socket,
}

impl Conn {
    fn new(ctx: &zmq::Context, addr: &str) -> Self {
        let socket = ctx.socket(zmq::REQ).expect("REQ socket");
        socket
            .connect(addr)
            .unwrap_or_else(|e| panic!("connect {addr}: {e}"));
        Self { socket }
    }

    fn send(&self, req: &Request) -> Result<Reply, String> {
        let json = encode_request(req);
        self.socket
            .send(json.as_bytes(), 0)
            .map_err(|e| format!("send error: {e}"))?;

        let items = &mut [self.socket.as_poll_item(zmq::POLLIN)];
        zmq::poll(items, 5000).map_err(|e| format!("poll: {e}"))?;
        if !items[0].is_readable() {
            return Err("broker did not reply within 5 s".to_owned());
        }

        let raw = self
            .socket
            .recv_string(0)
            .map_err(|e| format!("recv: {e}"))?
            .map_err(|_| "non-UTF8 reply".to_owned())?;
        decode_reply(&raw)
    }
}

fn print_help() {
    println!(
        r#"Commands:
  /join <room>            Join a room
  /leave <room>           Leave a room
  /rooms                  List your rooms
  /users                  List all registered users
  /history <room> [n]     Fetch last n messages (default 20, max 100)
  /msg <room> <text>      Post a message
  /room <room>            Set active room for bare messages
  /help                   Show this help
  /quit                   Exit
  <text>                  Post to active room"#
    );
}

fn main() {
    env_logger::init();
    let args = Args::parse();
    let ctx = zmq::Context::new();
    let conn = Conn::new(&ctx, &args.rep_addr);

    let reg = Request::Register {
        username: args.username.clone(),
    };
    match conn.send(&reg) {
        Ok(Reply::Ok) => println!("Registered as '{}'", args.username),
        Ok(Reply::Err { ref reason }) => println!("Note: {reason} (continuing)"),
        Ok(r) => println!("unexpected reply: {r:?}"),
        Err(e) => {
            eprintln!("ERROR: cannot reach broker: {e}");
            std::process::exit(1);
        }
    }

    print_help();

    let stdin = std::io::stdin();
    let mut active_room: Option<String> = None;

    use std::io::BufRead;
    use std::io::Write;

    print!("> ");
    let _ = std::io::stdout().flush();

    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l.trim().to_owned(),
            Err(_) => break,
        };

        if line.is_empty() {
            print!("> ");
            let _ = std::io::stdout().flush();
            continue;
        }

        if line.starts_with('/') {
            let parts: Vec<&str> = line.splitn(3, ' ').collect();
            match parts[0] {
                "/quit" => break,
                "/help" => print_help(),
                "/room" => {
                    if parts.len() < 2 {
                        println!("usage: /room <name>");
                    } else {
                        active_room = Some(parts[1].to_owned());
                        println!("Active room: {}", parts[1]);
                    }
                }
                "/join" => {
                    if parts.len() < 2 {
                        println!("usage: /join <room>");
                    } else {
                        let room = parts[1].to_owned();
                        let req = Request::Join {
                            username: args.username.clone(),
                            room: room.clone(),
                        };
                        match conn.send(&req) {
                            Ok(Reply::Ok) => {
                                if active_room.is_none() {
                                    active_room = Some(room.clone());
                                }
                                println!("Joined {room}");
                            }
                            Ok(Reply::Err { reason }) => println!("Error: {reason}"),
                            Ok(r) => println!("unexpected: {r:?}"),
                            Err(e) => eprintln!("ERROR: {e}"),
                        }
                    }
                }
                "/leave" => {
                    if parts.len() < 2 {
                        println!("usage: /leave <room>");
                    } else {
                        let room = parts[1].to_owned();
                        let req = Request::Leave {
                            username: args.username.clone(),
                            room: room.clone(),
                        };
                        match conn.send(&req) {
                            Ok(Reply::Ok) => {
                                if active_room.as_deref() == Some(&room) {
                                    active_room = None;
                                }
                                println!("Left {room}");
                            }
                            Ok(Reply::Err { reason }) => println!("Error: {reason}"),
                            Ok(r) => println!("unexpected: {r:?}"),
                            Err(e) => eprintln!("ERROR: {e}"),
                        }
                    }
                }
                "/users" => match conn.send(&Request::ListUsers {}) {
                    Ok(Reply::OkUsers { users }) => {
                        println!("Users ({}):", users.len());
                        for u in users {
                            println!("  {} (last seen: {})", u.username, u.last_seen);
                        }
                    }
                    Ok(Reply::Err { reason }) => println!("Error: {reason}"),
                    Ok(r) => println!("unexpected: {r:?}"),
                    Err(e) => eprintln!("ERROR: {e}"),
                },
                "/rooms" => {
                    let req = Request::ListRooms {
                        username: args.username.clone(),
                    };
                    match conn.send(&req) {
                        Ok(Reply::OkRooms { rooms }) => {
                            println!("Your rooms: {}", rooms.join(", "));
                        }
                        Ok(Reply::Err { reason }) => println!("Error: {reason}"),
                        Ok(r) => println!("unexpected: {r:?}"),
                        Err(e) => eprintln!("ERROR: {e}"),
                    }
                }
                "/history" => {
                    if parts.len() < 2 {
                        println!("usage: /history <room> [limit]");
                    } else {
                        let room = parts[1].to_owned();
                        let limit: u32 = parts
                            .get(2)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(20);
                        let req = Request::History {
                            room: room.clone(),
                            limit,
                        };
                        match conn.send(&req) {
                            Ok(Reply::OkHistory { messages }) => {
                                println!("-- History for {room} --");
                                for m in &messages {
                                    println!("[{}] {}: {}", m.ts, m.username, m.text);
                                }
                                println!("-- {} messages --", messages.len());
                            }
                            Ok(Reply::Err { reason }) => println!("Error: {reason}"),
                            Ok(r) => println!("unexpected: {r:?}"),
                            Err(e) => eprintln!("ERROR: {e}"),
                        }
                    }
                }
                "/msg" => {
                    if parts.len() < 3 {
                        println!("usage: /msg <room> <text>");
                    } else {
                        let room = parts[1].to_owned();
                        let text = parts[2].to_owned();
                        let req = Request::Post {
                            username: args.username.clone(),
                            room,
                            text,
                        };
                        match conn.send(&req) {
                            Ok(Reply::Ok) => {}
                            Ok(Reply::Err { reason }) => println!("Error: {reason}"),
                            Ok(r) => println!("unexpected: {r:?}"),
                            Err(e) => eprintln!("ERROR: {e}"),
                        }
                    }
                }
                other => println!("unknown command '{other}', type /help"),
            }
        } else {
            match &active_room {
                Some(room) => {
                    let req = Request::Post {
                        username: args.username.clone(),
                        room: room.clone(),
                        text: line,
                    };
                    match conn.send(&req) {
                        Ok(Reply::Ok) => {}
                        Ok(Reply::Err { reason }) => println!("Error: {reason}"),
                        Ok(r) => println!("unexpected: {r:?}"),
                        Err(e) => eprintln!("ERROR: {e}"),
                    }
                }
                None => println!("No active room. Use /join <room> first."),
            }
        }

        print!("> ");
        let _ = std::io::stdout().flush();
    }

    println!("Bye!");
}