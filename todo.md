## Implementation Priority

| # | Feature | Why | Complexity |
|---|---------|-----|------------|
| 1 | **Retry policy** | Unified retry logic instead of scattered code | Low |
| 2 | **Rate limiter** | Protect downstream from overload | Low |
| 5 | **Priority queue** | Prioritize critical tasks | Medium |
| 6 | **Health check / metrics** | Production monitoring | Medium |

---

## Summary

**Rate limiter is needed** — it doesn't duplicate backoff or circuit breaker; it operates at a different stage.

**Recommended order:**
1. Execution timeout (protection against hung workers)
2. Rate limiter (request rate control)
3. Retry policy (unified retry logic)
4. Dead letter queue (failure handling)
