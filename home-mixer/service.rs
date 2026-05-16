use tonic::{Request, Response, Status};

pub mod proto {
    tonic::include_proto!("home_mixer");
}

use proto::{scored_posts_service_server::ScoredPostsService, ScoredPostsRequest, ScoredPostsResponse, ScoredPost};

#[derive(Debug, Default)]
pub struct MyScoredPostsService {}

#[tonic::async_trait]
impl ScoredPostsService for MyScoredPostsService {
    async fn get_scored_posts(
        &self,
        request: Request<ScoredPostsRequest>,
    ) -> Result<Response<ScoredPostsResponse>, Status> {
        let req = request.into_inner();
        let user_id = req.user_id;

        // TODO: Integrate with Candidate Pipeline:
        // - Hydrate query
        // - Source candidates from Thunder (in-network) and Phoenix (out-of-network)
        // - Apply filters (duplicates, blocked authors, etc.)
        // - Score using Phoenix (Grok transformer) and weighted scoring
        // - Apply author diversity attenuation
        // - Select top N
        // - Post-selection filters

        // Stub: Return dummy scored posts for now
        let mut posts = Vec::new();
        for i in 1..=req.max_results.min(20) {
            posts.push(ScoredPost {
                post_id: i as i64,
                content: format!("Sample post for user {} - {}", user_id, i),
                author_id: (i * 10) as i64,
                score: 0.9 - (i as f64 * 0.01),
                engagement_predictions: vec!["like:0.8".to_string(), "reply:0.3".to_string()],
                media_url: Some("https://example.com/media.jpg".to_string()),
            });
        }

        let response = ScoredPostsResponse {
            posts,
            next_token: Some("next-page-token".to_string()),
        };

        Ok(Response::new(response))
    }
}