// Mock schema definitions for thunder

use thrift::protocol::{TBinaryInputProtocol, TSerializable};

#[derive(Debug, Clone)]
pub struct Event {
    pub event_type: String,
    pub timestamp: i64,
}

impl TSerializable for Event {
    fn read_from_in_protocol<P: thrift::protocol::TInputProtocol>(_protocol: &mut P) -> thrift::Result<Self> {
        Ok(Self {
            event_type: "mock".to_string(),
            timestamp: 0,
        })
    }

    fn write_to_out_protocol<P: thrift::protocol::TOutputProtocol>(&self, _protocol: &mut P) -> thrift::Result<()> {
        Ok(())
    }
}

pub mod events {
    use super::*;

    pub type Event = super::Event;
}

#[derive(Debug, Clone)]
pub struct TweetEvent {
    pub tweet_id: String,
    pub user_id: String,
    pub event_type: String,
}

impl TSerializable for TweetEvent {
    fn read_from_in_protocol<P: thrift::protocol::TInputProtocol>(_protocol: &mut P) -> thrift::Result<Self> {
        Ok(Self {
            tweet_id: "mock".to_string(),
            user_id: "mock".to_string(),
            event_type: "mock".to_string(),
        })
    }

    fn write_to_out_protocol<P: thrift::protocol::TOutputProtocol>(&self, _protocol: &mut P) -> thrift::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct TweetEventData {
    pub tweet: Tweet,
    pub event: TweetEvent,
}

pub mod tweet_events {
    use super::*;

    pub type TweetEvent = super::TweetEvent;
    pub type TweetEventData = super::TweetEventData;
}

#[derive(Debug, Clone)]
pub struct Tweet {
    pub id: String,
    pub user_id: String,
    pub content: String,
    pub created_at: i64,
    pub media: Option<Vec<MediaItem>>,
    pub core_data: Option<CoreData>,
}

#[derive(Debug, Clone)]
pub struct MediaItem {
    pub media_info: Option<MediaInfo>,
}

#[derive(Debug, Clone)]
pub struct CoreData {
    pub created_at_secs: Option<i64>,
    pub nullcast: Option<bool>,
    pub reply: Option<ReplyData>,
    pub share: Option<ShareData>,
    pub conversation_id: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ReplyData {
    pub in_reply_to_status_id: Option<i64>,
    pub in_reply_to_user_id: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ShareData {
    pub source_status_id: Option<i64>,
    pub source_user_id: Option<i64>,
}

pub mod tweet {
    use super::*;

    pub type Tweet = super::Tweet;
}

#[derive(Debug, Clone)]
pub enum MediaInfo {
    VideoInfo(VideoInfo),
    ImageInfo(ImageInfo),
}

#[derive(Debug, Clone)]
pub struct VideoInfo {
    pub duration_ms: i64,
    pub bitrate: i32,
}

#[derive(Debug, Clone)]
pub struct ImageInfo {
    pub width: i32,
    pub height: i32,
}

pub mod tweet_media {
    use super::*;

    pub type MediaInfo = super::MediaInfo;
}
