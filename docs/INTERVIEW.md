# Interview Questions

1. **What delivery guarantee does QueueCraft provide?** At least once.
2. **Why at least once?** A crash between execution and acknowledgment can duplicate work.
3. **How does priority work?** Separate high, normal and low ready queues.
4. **How are scheduled jobs handled?** Delayed storage releases them after run time.
5. **What backoff formula is used?** 2^(attempt-1), capped at 30 seconds.
6. **What is a dead-letter queue?** A terminal location for exhausted jobs.
7. **How does idempotency work?** A key maps to an existing job ID.
8. **What cancellation guarantee exists?** Terminal cancellation only for queued or scheduled jobs.
9. **What happens on worker crash?** A production lease must requeue unacknowledged work.
10. **How should Redis fit?** It can provide atomic queue operations and fast state.
11. **How does PostgreSQL SKIP LOCKED work?** Workers claim unlocked pending rows atomically.
12. **Why not exactly once?** Distributed systems cannot fully guarantee it across external side effects.
13. **What is graceful shutdown?** Stop intake, finish or requeue active work, then exit.
14. **How are worker heartbeats used?** Detect stale workers and reclaim leases.
15. **What is a split-brain risk?** Multiple owners can act on the same job.
16. **How prevent duplicate execution?** Idempotency keys and external deduplication.
17. **What is a poison pill?** A payload that repeatedly crashes workers.
18. **How handle it?** Circuit limits and a dead-letter threshold.
19. **Why cap retries?** Prevent infinite resource consumption.
20. **What metrics matter?** Queue depth, age, throughput, retries and worker utilization.
21. **How measure queue latency?** Dequeued time minus eligible time.
22. **How scale workers?** Add stateless consumers in front of shared durable state.
23. **How scale Redis queues?** Partition or shard by queue and tenant.
24. **How configure rate limiting?** Token buckets with worker and queue scopes.
25. **What timeout ownership is useful?** Broker lease plus handler execution timeout.
26. **How reconcile history?** Append immutable events with unique job IDs.
27. **What race exists during cancellation?** Cancellation may arrive after a claim.
28. **How handle that race?** Compare-and-set job state from running to cancelled.
29. **Why use FastAPI?** It provides typed HTTP APIs and OpenAPI.
30. **What should production add?** Durable broker, leases, auth, TLS and distributed tracing.
