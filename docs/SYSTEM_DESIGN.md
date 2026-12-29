# System Design

The MVP separates API, ready queues, delayed queues, workers and history in memory. Production should use Redis Streams or PostgreSQL SKIP LOCKED for atomic claims, append-only job history and leased worker ownership. At-least-once semantics require handler idempotency keys. Horizontal workers can scale, while Redis/PostgreSQL becomes the coordination bottleneck.
