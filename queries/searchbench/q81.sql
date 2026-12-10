SELECT "Timestamp", "ServiceName", "SeverityText", "Body" FROM hits WHERE "ServiceName" = 'cart' AND "Timestamp" BETWEEN '2025-09-23T00:00:00Z' AND '2025-09-23T00:30:00Z' LIMIT 100;
