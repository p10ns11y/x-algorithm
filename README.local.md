# Running X-Algorithm Locally

This guide explains how to set up and run the X For You feed algorithm locally using Docker and mock services.

## Prerequisites

- Docker and Docker Compose
- At least 8GB RAM (for ML models)
- At least 10GB free disk space

## Quick Start

1. **Clone and setup**:
   ```bash
   git clone <repository>
   cd x-algorithm
   ```

2. **Start all services**:
   ```bash
   docker-compose up --build
   ```

3. **Test the system**:
   ```bash
   # Test Home Mixer (gRPC service)
   grpcurl -plaintext localhost:50051 list

   # Test Phoenix prediction service
   curl http://localhost:50053/health

   # Test Phoenix retrieval service
   curl http://localhost:50054/health
   ```

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        DOCKER NETWORK                           │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐          │
│  │ Home Mixer  │◄──►│   Thunder   │    │   Phoenix   │          │
│  │ (gRPC:50051)│    │ (gRPC:50052)│    │ (ML Models) │          │
│  └─────────────┘    └─────────────┘    └─────────────┘          │
│           │                    │                       │         │
│           ▼                    ▼                       ▼         │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐          │
│  │   Gizmoduck │◄──►│   Strato    │◄──►│     Kafka    │          │
│  │ (Mock:50055)│    │ (Mock:50056)│    │ (Streaming) │          │
│  └─────────────┘    └─────────────┘    └─────────────┘          │
│                                                                 │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐          │
│  │     TES     │    │     VF      │    │     UAS     │          │
│  │ (Mock:50057)│    │ (Mock:50058)│    │ (Mock:50059)│          │
│  └─────────────┘    └─────────────┘    └─────────────┘          │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## Services

### Core Services

- **Home Mixer** (port 50051): Main orchestration service that combines candidates from Thunder and Phoenix
- **Thunder** (port 50052): In-memory post store for recent content from followed users
- **Phoenix Prediction** (port 50053): ML model for engagement prediction
- **Phoenix Retrieval** (port 50054): ML model for content discovery

### Infrastructure

- **Kafka** (port 9092): Message broker for real-time post ingestion
- **Zookeeper** (port 2181): Kafka coordination service

### Mock Services

All external microservices are mocked to allow local development:

- **Gizmoduck** (port 50055): User service (profiles, following lists)
- **Strato** (port 50056): Caching/storage service
- **TES** (port 50057): Tweet Entity Service (post metadata)
- **VF** (port 50058): Visibility Filtering (content safety)
- **UAS** (port 50059): User Action Sequence (engagement history)

## Development Workflow

### 1. Modify Code

- Edit Rust code in `home-mixer/`, `thunder/`, `candidate-pipeline/`
- Edit Python code in `phoenix/`
- Edit mocks in `mocks/`

### 2. Rebuild Services

```bash
# Rebuild all services
docker-compose up --build

# Rebuild specific service
docker-compose up --build home-mixer

# Rebuild and follow logs
docker-compose up --build --follow home-mixer
```

### 3. Test Changes

```bash
# Test Home Mixer gRPC endpoint
grpcurl -plaintext -d '{"viewer_id": 1}' localhost:50051 xai.home_mixer.ScoredPostsService.GetScoredPosts

# Check service logs
docker-compose logs home-mixer
```

## Mock Data

The system includes mock data for testing:

### Users
- User 1: Follows users 2, 3, 4, 5
- User 2: Follows users 1, 3, 6
- User 3: Follows users 1, 2, 4

### Posts
Mock posts are generated with realistic engagement patterns for testing the ML models.

## Troubleshooting

### Common Issues

1. **Port conflicts**: Ensure ports 50051-50059 and 9092 are available
2. **Memory issues**: Phoenix ML models require significant RAM
3. **Build failures**: Ensure Docker has sufficient resources

### Logs and Debugging

```bash
# View all logs
docker-compose logs

# View specific service logs
docker-compose logs home-mixer

# Follow logs in real-time
docker-compose logs --follow home-mixer

# Check service health
docker-compose ps
```

### Reset Everything

```bash
# Stop and remove all containers
docker-compose down -v

# Clean rebuild
docker-compose up --build --force-recreate
```

## Next Steps

Once the system is running locally, you can:

1. **Add real data**: Replace mock services with real implementations
2. **Tune ML models**: Modify Phoenix models and retrain
3. **Add new features**: Extend the candidate pipeline
4. **Performance testing**: Load test the system
5. **Integration testing**: Add comprehensive test suites

## Contributing

When making changes:

1. Test locally using the Docker setup
2. Update mock data if needed
3. Add documentation for new features
4. Ensure all services start without errors
