use crate::candidate_pipeline::candidate::PostCandidate;
use crate::candidate_pipeline::candidate_features::MediaInfo;
use crate::candidate_pipeline::query::ScoredPostsQuery;
use crate::clients::tweet_entity_service_client::TESClient;
use std::sync::Arc;
use tonic::async_trait;
use xai_candidate_pipeline::hydrator::Hydrator;

pub struct VideoDurationCandidateHydrator {
    pub tes_client: Arc<dyn TESClient + Send + Sync>,
}

impl VideoDurationCandidateHydrator {
    pub async fn new(tes_client: Arc<dyn TESClient + Send + Sync>) -> Self {
        Self { tes_client }
    }
}

#[async_trait]
impl Hydrator<ScoredPostsQuery, PostCandidate> for VideoDurationCandidateHydrator {
    #[xai_stats_macro::receive_stats]
    async fn hydrate(
        &self,
        _query: &ScoredPostsQuery,
        candidates: &[PostCandidate],
    ) -> Result<Vec<PostCandidate>, String> {
        let client = &self.tes_client;

        let tweet_ids = candidates.iter().map(|c| c.tweet_id).collect::<Vec<_>>();

        let post_features = client.get_tweet_media_entities(tweet_ids.clone()).await;
        let post_features = post_features.map_err(|e| e.to_string())?;

        let mut hydrated_candidates = Vec::with_capacity(candidates.len());
        for tweet_id in tweet_ids {
            let post_features = post_features.get(&tweet_id);
            let media_entities = post_features.and_then(|x| x.as_ref());

            let video_duration_ms = media_entities.and_then(|entities| {
                entities.iter().find_map(|entity| {
                    if let Some(MediaInfo::VideoInfo(video_info)) = &entity.media_info {
                        Some(video_info.duration_millis)
                    } else {
                        None
                    }
                })
            });

            let hydrated = PostCandidate {
                video_duration_ms,
                ..Default::default()
            };
            hydrated_candidates.push(hydrated);
        }

        Ok(hydrated_candidates)
    }

    fn update(&self, candidate: &mut PostCandidate, hydrated: PostCandidate) {
        candidate.video_duration_ms = hydrated.video_duration_ms;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tonic::async_trait;
    use crate::candidate_pipeline::candidate::PostCandidate;
    use crate::candidate_pipeline::candidate_features::MediaInfo;
    use crate::candidate_pipeline::query::ScoredPostsQuery;

    // Mock TESClient
    struct MockTESClient {
        response: Option<Result<std::collections::HashMap<i64, Vec<crate::candidate_pipeline::candidate_features::MediaEntity>>, String>>,
    }

    impl MockTESClient {
        fn new(response: Option<Result<std::collections::HashMap<i64, Vec<crate::candidate_pipeline::candidate_features::MediaEntity>>, String>>) -> Self {
            Self { response }
        }
    }

    #[async_trait]
    impl crate::clients::tweet_entity_service_client::TESClient for MockTESClient {
        async fn get_tweet_core_datas(&self, _tweet_ids: Vec<i64>) -> Result<std::collections::HashMap<i64, crate::candidate_pipeline::candidate_features::TweetCoreData>, String> {
            unimplemented!()
        }

        async fn get_tweet_media_entities(&self, _tweet_ids: Vec<i64>) -> Result<std::collections::HashMap<i64, Vec<crate::candidate_pipeline::candidate_features::MediaEntity>>, String> {
            self.response.clone().unwrap_or(Ok(std::collections::HashMap::new()))
        }
    }

    #[tokio::test]
    async fn test_hydrate_success_with_video() {
        let mut media_map = std::collections::HashMap::new();
        media_map.insert(123, vec![
            crate::candidate_pipeline::candidate_features::MediaEntity {
                media_info: Some(MediaInfo::VideoInfo(crate::candidate_pipeline::candidate_features::VideoInfo {
                    duration_millis: 5000,
                })),
                ..Default::default()
            }
        ]);
        let mock_client = Arc::new(MockTESClient::new(Some(Ok(media_map))));
        let hydrator = VideoDurationCandidateHydrator {
            tes_client: mock_client as Arc<dyn crate::clients::tweet_entity_service_client::TESClient + Send + Sync>,
        };

        let candidates = vec![
            PostCandidate {
                tweet_id: 123,
                ..Default::default()
            }
        ];

        let query = ScoredPostsQuery::default();
        let result = hydrator.hydrate(&query, &candidates).await;

        assert!(result.is_ok());
        let hydrated = result.unwrap();
        assert_eq!(hydrated.len(), 1);
        assert_eq!(hydrated[0].video_duration_ms, Some(5000));
    }

    #[tokio::test]
    async fn test_hydrate_no_video() {
        let mut media_map = std::collections::HashMap::new();
        media_map.insert(123, vec![
            crate::candidate_pipeline::candidate_features::MediaEntity {
                media_info: Some(MediaInfo::ImageInfo(crate::candidate_pipeline::candidate_features::ImageInfo::default())),
                ..Default::default()
            }
        ]);
        let mock_client = Arc::new(MockTESClient::new(Some(Ok(media_map))));
        let hydrator = VideoDurationCandidateHydrator {
            tes_client: mock_client as Arc<dyn crate::clients::tweet_entity_service_client::TESClient + Send + Sync>,
        };

        let candidates = vec![
            PostCandidate {
                tweet_id: 123,
                ..Default::default()
            }
        ];

        let query = ScoredPostsQuery::default();
        let result = hydrator.hydrate(&query, &candidates).await;

        assert!(result.is_ok());
        let hydrated = result.unwrap();
        assert_eq!(hydrated.len(), 1);
        assert_eq!(hydrated[0].video_duration_ms, None);
    }

    #[tokio::test]
    async fn test_hydrate_empty_candidates() {
        let mock_client = Arc::new(MockTESClient::new(Some(Ok(std::collections::HashMap::new()))));
        let hydrator = VideoDurationCandidateHydrator {
            tes_client: mock_client as Arc<dyn crate::clients::tweet_entity_service_client::TESClient + Send + Sync>,
        };

        let candidates = vec![];

        let query = ScoredPostsQuery::default();
        let result = hydrator.hydrate(&query, &candidates).await;

        assert!(result.is_ok());
        let hydrated = result.unwrap();
        assert_eq!(hydrated.len(), 0);
    }

    #[test]
    fn test_update() {
        let mock_client = Arc::new(MockTESClient::new(None));
        let hydrator = VideoDurationCandidateHydrator {
            tes_client: mock_client as Arc<dyn crate::clients::tweet_entity_service_client::TESClient + Send + Sync>,
        };

        let mut candidate = PostCandidate {
            video_duration_ms: None,
            ..Default::default()
        };

        let hydrated = PostCandidate {
            video_duration_ms: Some(10000),
            ..Default::default()
        };

        hydrator.update(&mut candidate, hydrated);

        assert_eq!(candidate.video_duration_ms, Some(10000));
    }
}
