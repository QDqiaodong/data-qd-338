from test_probe import exercise


results = exercise()
print(f"planned={len(results)} dispatched={sum(r.service_ns is not None for r in results)}")
for result in results:
    print(f"tick={result.planned} outcome={result.outcome} status={result.status}")
