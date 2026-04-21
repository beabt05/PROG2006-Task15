use clap::Parser;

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
}

fn main() {
    env_logger::init();
    let args = Args::parse();
    let ctx = zmq::Context::new();
    let _conn = Conn::new(&ctx, &args.rep_addr);
}