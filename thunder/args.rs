// Mock args definitions for thunder

use clap::Args as ClapArgs;

#[derive(Debug, Clone, ClapArgs)]
pub struct Args {
    #[arg(long)]
    pub kafka_bootstrap_servers: Option<String>,

    #[arg(long)]
    pub kafka_group_id: Option<String>,

    #[arg(long)]
    pub strato_host: Option<String>,

    #[arg(long)]
    pub strato_port: Option<u16>,

    #[arg(long)]
    pub sasl_password: Option<String>,

    #[arg(long)]
    pub min_video_duration_ms: Option<i64>,

    #[arg(long)]
    pub lag_monitor_interval_secs: Option<u64>,

    #[arg(long)]
    pub kafka_batch_size: Option<usize>,

    #[arg(long)]
    pub kafka_num_threads: Option<usize>,

    #[arg(long)]
    pub tweet_events_num_partitions: Option<i32>,

    #[arg(long)]
    pub is_serving: Option<bool>,

    #[arg(long)]
    pub security_protocol: Option<String>,

    #[arg(long)]
    pub sasl_mechanism: Option<String>,

    #[arg(long)]
    pub sasl_username: Option<String>,

    #[arg(long)]
    pub producer_sasl_mechanism: Option<String>,

    #[arg(long)]
    pub producer_sasl_username: Option<String>,

    #[arg(long)]
    pub auto_offset_reset: Option<String>,

    #[arg(long)]
    pub fetch_timeout_ms: Option<i32>,

    #[arg(long)]
    pub skip_to_latest: Option<bool>,

    #[arg(long)]
    pub post_retention_seconds: Option<i64>,
}
