Distributed URL Shortener | Python, FastAPI, Redis, Kafka, ClickHouse, Docker, Kubernetes | Jan. 2026 – Feb. 2026
  • Designed a high-concurrency URL shortening service with deterministic hash sharding, Redis two-level caching, Bloom Filter negative filtering, and atomic Lua-based rate limiting for resilient read traffic
  • Implemented an asynchronous click-event pipeline with Kafka and ClickHouse analytics, including privacy-preserving visitor hashing, deduplication-ready event IDs, and eventual-consistency boundaries between redirects and reporting
  • Containerized and deployed the service with Docker Compose and Kubernetes, adding health probes, graceful fallbacks, configurable replicas, and an interview-ready design for CAP trade-offs, cache invalidation, and horizontal scaling

