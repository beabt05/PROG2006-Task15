# TASK 15 - Distributed Chat in Rust with ZeroMQ and Redis


## Quick start

### Setup requirments

```
# macOS
brew install zmq redis

# Debian / Ubuntu
sudo apt install libzmq3-dev redis-server
```

Start Redis:

```bash
redis-server &
```

Build everything:

```bash
cargo build
```

Run the broker:

```bash
cargo run --bin broker
# or with custom addresses:
cargo run --bin broker -- \
  --rep-addr tcp://*:5555 \
  --pub-addr tcp://*:5556 \
  --redis-url redis://127.0.0.1:6379/ \
  --presence-ttl 30
```

Run a client:

```bash
cargo run --bin client -- --username alice
# or point at a remote broker:
cargo run --bin client -- \
  --username alice \
  --rep-addr tcp://192.168.1.10:5555 \
  --pub-addr tcp://192.168.1.10:5556
```

Run the end-to-end test suite (Redis must be running):

```bash
cargo test
```

Lint (must be clean):

```bash
cargo clippy -- -D warnings
```

---

## Client commands

| Command | Description |
|---|---|
| `/join <room>` | Join a room (creates it if needed) |
| `/leave <room>` | Leave a room |
| `/rooms` | List your current rooms |
| `/users` | List all registered users |
| `/history <room> [n]` | Fetch last n messages (default 20, max 100) |
| `/msg <room> <text>` | Post to a specific room |
| `/room <room>` | Set active room for bare text |
| `/help` | Show help |
| `/quit` | Exit |
| `<text>` | Post to active room |

---

## Design decisions

### Wire encoding: JSON

**Choice:** JSON (via `serde_json`).

**Rationale:**  
The two realistic options are JSON and a custom binary format.

- **Debuggability:** JSON frames can be inspected with `tcpdump` or a simple `println!`. A custom binary format requires a separate decoder to inspect traffic. For a group exercise where interoperability between different students' brokers is the primary goal, this matters greatly.
- **Interoperability:** Every group member must be able to connect their client to any other member's broker. JSON is self-describing — a new field added by one student does not break another student's parser, because `serde_json` ignores unknown fields by default. A custom binary format breaks the moment anyone adds or reorders a field.
- **Implementation cost:** JSON with `serde`/`serde_json` is essentially zero-cost to implement. A custom binary format requires writing and maintaining a codec on both sides.
- **Performance:** Not a concern here. Message volume is tiny. JSON serialization overhead is irrelevant.

Custom binary formats win when throughput or payload size is critical. Neither applies here.

---

### ZMQ socket patterns

#### Client → Broker: REQ / REP

Each client command is a synchronous request/reply: the client sends one frame, the broker replies with one frame, then the cycle repeats.

REQ/REP is the correct pattern because:

- Commands have exactly one response (e.g. `REGISTER` → `OK` or `ERR`).
- The client must wait for acknowledgement before proceeding.
- It naturally enforces back-pressure: the client cannot flood the broker.

Why not the others?

- **PUSH/PULL:** fire-and-forget; client cannot receive a reply.
- **ROUTER/DEALER:** correct for multiplexed async pipelines, but adds complexity without benefit for a simple command/reply protocol.
- **PUB/SUB:** one-directional broadcast; cannot carry replies.

#### Broker → Clients: PUB / SUB

Events (messages posted, users joining/leaving, presence evictions) must be broadcast to all interested clients without the broker knowing who is connected.

PUB/SUB is the correct pattern because:

- The broker does not need to track subscriber identities — it just publishes to a topic.
- Clients subscribe to exactly the room names they are in, filtering at the ZMQ level.
- New subscribers can connect and disconnect at any time without the broker changing state.

The PUB frame format is `ROOM_NAME\nJSON_EVENT\n`. ZMQ's prefix-matching subscription mechanism routes only the relevant rooms to each client.

Why not the others?

- **PUSH/PULL:** distributes round-robin to workers; cannot broadcast the same message to multiple recipients.
- **REQ/REP:** the broker would need to know all client addresses in advance.
- **ROUTER/DEALER:** requires the broker to maintain a list of connected clients, breaking the stateless property.

---

### Redis schema

All shared state lives in Redis. The broker is stateless beyond its ZMQ sockets.

| Key | Type | Contents |
|---|---|---|
| `chat:users` | HASH | `username → last_seen_unix_secs` |
| `chat:presence:<username>` | STRING | `"1"` with TTL = `--presence-ttl` seconds |
| `chat:room:<room>:members` | SET | Set of usernames currently in the room |
| `chat:user:<username>:rooms` | SET | Set of rooms the user is currently in |
| `chat:room:<room>:history` | LIST | JSON-encoded messages, right = newest |

**Why these types?**

- **HASH for users:** `HGETALL` returns all users in one round-trip. `HEXISTS` checks membership in O(1).
- **STRING with TTL for presence:** Redis's built-in key expiry is the simplest possible presence mechanism. No background job is needed to remove stale entries — Redis does it automatically.
- **SET for room members and user rooms:** Sets give O(1) `SADD`, `SREM`, `SISMEMBER`, and `SMEMBERS`. Both directions (room→users, user→rooms) are stored so either lookup is efficient.
- **LIST for history:** `RPUSH` appends to the right; `LRANGE -N -1` retrieves the last N entries; `LTRIM -100 -1` caps the list at 100 entries.

---

### Command set

All frames are JSON objects. Requests include a `"cmd"` field; replies include a `"status"` field; events include an `"event"` field.

#### Requests (client → broker)

| `cmd` | Fields | Description |
|---|---|---|
| `REGISTER` | `username: String` | Register a new user. Fails if taken. |
| `JOIN` | `username, room: String` | Join a room. Creates it implicitly. |
| `LEAVE` | `username, room: String` | Leave a room. |
| `POST` | `username, room, text: String` | Post a message. User must be a member. |
| `LIST_USERS` | _(none)_ | Return all registered users. |
| `LIST_ROOMS` | `username: String` | Return rooms the user is in. |
| `HISTORY` | `room: String, limit: u32` | Return last `limit` messages (≤ 100). |
| `PING` | `username: String` | Refresh presence TTL. |

#### Replies (broker → client)

| `status` | Additional fields | Meaning |
|---|---|---|
| `OK` | _(none)_ | Command succeeded. |
| `OK_USERS` | `users: [{username, last_seen}]` | Reply to LIST_USERS. |
| `OK_ROOMS` | `rooms: [String]` | Reply to LIST_ROOMS. |
| `OK_HISTORY` | `messages: [{username, text, ts}]` | Reply to HISTORY. |
| `ERR` | `reason: String` | Command failed. Human-readable reason. |

#### Events (broker → clients via PUB)

PUB frame: `ROOM_NAME\n` + JSON on the next line.

| `event` | Fields | Description |
|---|---|---|
| `MESSAGE` | `room, username, text: String; ts: u64` | A message was posted. |
| `JOINED` | `room, username: String` | A user joined the room. |
| `LEFT` | `room, username: String` | A user left the room. |
| `EVICTED` | `room, username: String` | A user was evicted by presence expiry. |

---

### Presence semantics

**Mechanism:** When a user joins or posts, the broker sets a Redis key `chat:presence:<username>` with a TTL of `--presence-ttl` seconds (default 30). The client sends a `PING` every `--ping-interval` seconds (default 10) to renew the TTL.

**Detection:** The broker runs a sweep every 5 seconds. For every registered user it checks `EXISTS chat:presence:<username>`. If the key is absent, the user's TTL has elapsed. The broker then:

1. Removes the user from all their room membership sets.
2. Clears the user's room list.
3. Publishes an `EVICTED` event to each affected room.

**Threshold:** 30 seconds (configurable). With a 10 s ping interval, clients get at least two missed pings before eviction. This tolerates short network hiccups without false positives.

**Limitation:** The user remains in `chat:users` after eviction — registration is persistent, presence is ephemeral. They must `/join` rooms again after reconnecting.

---

### History semantics

- **Capacity:** The last **100 messages per room** are kept (`LTRIM` enforces this on every `POST`).
- **New joiners:** Any user can call `HISTORY` on any room regardless of membership. History is not secret — restricting it would require extra access-control logic with no clear benefit.
- **Persistence:** History survives broker restarts (it lives in Redis). It does not survive `FLUSHDB`.

---

### Error handling

| Situation | Client behaviour |
|---|---|
| Broker unreachable at startup | Print error, exit with code 1. |
| Broker does not reply within 5 s | Print error message, continue. |
| `ERR` reply from broker | Print `"Error: <reason>"`, continue. |
| Non-UTF-8 frame | Log and skip. |
| Heartbeat failure | Log warning, try again next interval. |

---

## Repository structure

```
.
├── Cargo.toml    
├── protocol/           
│   └── src/lib.rs
├── broker/
│   ├── src/main.rs     
│   └── tests/e2e.rs    
├── client/
│   └── src/main.rs     
└── README.md
```

---

## Crate versions

| Crate | Version | Purpose |
|---|---|---|
| `zmq` | 0.10 | ZeroMQ bindings (sync) |
| `redis` | 0.25 | Redis client (blocking API) |
| `clap` | 4.6 | CLI argument parsing |
| `serde` | 1 | Serialization framework |
| `serde_json` | 1.0 | JSON encoding |
| `log` | 0.4 | Logging facade |
| `env_logger` | 0.11 | Stderr logger backend |