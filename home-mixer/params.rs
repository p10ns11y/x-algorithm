/// Configuration parameters for Home Mixer (placeholder)
pub const MAX_GRPC_MESSAGE_SIZE: usize = 100 * 1024 * 1024; // 100MB
pub const DEFAULT_CHUNK_SIZE: usize = 100;
pub const DEFAULT_RELOAD_INTERVAL_MINUTES: u64 = 60;

// Phoenix related constants
pub const PHOENIX_MAX_RESULTS: usize = 500;

// Thunder related constants
pub const THUNDER_MAX_RESULTS: usize = 1000;

// Selector constants
pub const TOP_K_CANDIDATES_TO_SELECT: usize = 200;

// Weighted scorer constants
pub const FAV_WEIGHT: f32 = 1.0;
pub const REPLY_WEIGHT: f32 = 1.0;
pub const RETWEET_WEIGHT: f32 = 1.0;
pub const PHOTO_EXPAND_WEIGHT: f32 = 1.0;
pub const CLICK_WEIGHT: f32 = 1.0;
pub const PROFILE_CLICK_WEIGHT: f32 = 1.0;
pub const VQV_WEIGHT: f32 = 2.0;
pub const SHARE_WEIGHT: f32 = 1.0;
pub const SHARE_VIA_DM_WEIGHT: f32 = 1.0;
pub const SHARE_VIA_COPY_LINK_WEIGHT: f32 = 1.0;
pub const DWELL_WEIGHT: f32 = 1.0;
pub const QUOTE_WEIGHT: f32 = 1.0;
pub const QUOTED_CLICK_WEIGHT: f32 = 1.0;
pub const CONT_DWELL_TIME_WEIGHT: f32 = 1.0;
pub const FOLLOW_AUTHOR_WEIGHT: f32 = 1.0;
pub const NOT_INTERESTED_WEIGHT: f32 = -1.0;
pub const BLOCK_AUTHOR_WEIGHT: f32 = -2.0;
pub const MUTE_AUTHOR_WEIGHT: f32 = -1.5;
pub const REPORT_WEIGHT: f32 = -3.0;

// Weights calculation constants
pub const WEIGHTS_SUM: f32 = 10.0;
pub const NEGATIVE_WEIGHTS_SUM: f32 = -2.5;
pub const NEGATIVE_SCORES_OFFSET: f32 = 1.0;

pub const MIN_VIDEO_DURATION_MS: u64 = 0;

// Additional missing constants
pub const MAX_POST_AGE: u64 = 14 * 24 * 60 * 60 * 1000; // 14 days in milliseconds
pub const RESULT_SIZE: usize = 500;

// User Action Sequence constants
pub const UAS_WINDOW_TIME_MS: i64 = 28 * 24 * 60 * 60 * 1000; // 28 days
pub const UAS_MAX_SEQUENCE_LENGTH: usize = 50;

// Author Diversity constants
pub const AUTHOR_DIVERSITY_DECAY: f32 = 0.9;
pub const AUTHOR_DIVERSITY_FLOOR: f32 = 0.8;

// OON (Out-of-Network) constants
pub const OON_WEIGHT_FACTOR: f32 = 0.8;

// Action weights (alternative names)
pub const FAVORITE_WEIGHT: f32 = 1.0; // Alternative name for FAV_WEIGHT
