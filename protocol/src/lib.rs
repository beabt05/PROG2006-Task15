use serde::{Deserialize, Serialize};

// Requests sent from the client to the broker

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(tag = "cmd", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Request {
    /// Register a new username. Fails if the name is already taken.
    Register { username: String },
    /// Join a room. Creates the room if it does not exist.
    Join { username: String, room: String },
    /// Leave a room.
    Leave { username: String, room: String },
    /// Send a message to a room. The user must be a member.
    Post {
        username: String,
        room: String,
        text: String,
    },
    /// Get a list of online users.
    ListUsers {},
    /// Get the rooms a user is currently in.
    ListRooms { username: String },
    /// Get the most recent messages from a room (limit max 100).
    History { room: String, limit: u32 },
    /// Let the broker know the user is still active.
    Ping { username: String },
}

// Replies sent from the broker back to the client

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(tag = "status", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Reply {
    Ok,
    OkUsers { users: Vec<UserInfo> },
    OkRooms { rooms: Vec<String> },
    OkHistory { messages: Vec<StoredMessage> },
    Err { reason: String },
}

impl Reply {
    /// Create an error reply from a message
    pub fn err(reason: impl Into<String>) -> Self {
        Reply::Err {
            reason: reason.into(),
        }
    }

    /// Check if the reply is not an error
    pub fn is_ok(&self) -> bool {
        !matches!(self, Reply::Err { .. })
    }
}

// Events sent from the broker to clients

/// Format: "topic\nJSON"
/// The topic is the room name.
#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(tag = "event", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Event {
    /// A user sent a message
    Message {
        room: String,
        username: String,
        text: String,
        ts: u64,
    },
    /// A user joined a room
    Joined { room: String, username: String },
    /// A user left a room
    Left { room: String, username: String },
    /// A user was removed due to inactivity
    Evicted { room: String, username: String },
}

impl Event {
    /// Get the topic (room name) for this event
    pub fn topic(&self) -> &str {
        match self {
            Event::Message { room, .. } => room,
            Event::Joined { room, .. } => room,
            Event::Left { room, .. } => room,
            Event::Evicted { room, .. } => room,
        }
    }

    /// Convert the event to a string: "TOPIC\nJSON\n"
    pub fn encode(&self) -> String {
        format!("{}\n{}\n", self.topic(), serde_json::to_string(self).unwrap())
    }

    /// Parse an event from a string
    pub fn decode(raw: &str) -> Option<Self> {
        let (_topic, json) = raw.split_once('\n')?;
        serde_json::from_str(json.trim()).ok()
    }
}

// Shared data structures

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UserInfo {
    pub username: String,
    pub last_seen: u64, // unix time in seconds
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StoredMessage {
    pub username: String,
    pub text: String,
    pub ts: u64, // unix time in seconds
}

// Helper functions for encoding/decoding requests and replies

pub fn encode_request(req: &Request) -> String {
    serde_json::to_string(req).expect("Request serialization never fails")
}

pub fn decode_request(s: &str) -> Result<Request, String> {
    serde_json::from_str(s).map_err(|e| e.to_string())
}

pub fn encode_reply(r: &Reply) -> String {
    serde_json::to_string(r).expect("Reply serialization never fails")
}

pub fn decode_reply(s: &str) -> Result<Reply, String> {
    serde_json::from_str(s).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_request() {
        let req = Request::Post {
            username: "alice".into(),
            room: "general".into(),
            text: "hello".into(),
        };
        let enc = encode_request(&req);
        let dec = decode_request(&enc).unwrap();
        assert!(matches!(dec, Request::Post { .. }));
    }

    #[test]
    fn round_trip_event() {
        let ev = Event::Message {
            room: "general".into(),
            username: "bob".into(),
            text: "hi".into(),
            ts: 1_700_000_000,
        };
        let enc = ev.encode();
        let dec = Event::decode(&enc).unwrap();
        assert!(matches!(dec, Event::Message { .. }));
    }

    #[test]
    fn event_topic_prefix() {
        let ev = Event::Joined {
            room: "rust".into(),
            username: "carol".into(),
        };
        let enc = ev.encode();
        assert!(enc.starts_with("rust\n"));
    }
}