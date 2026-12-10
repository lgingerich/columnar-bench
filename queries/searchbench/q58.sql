SELECT "ScopeName", count(*) AS cnt FROM hits WHERE ("Body" ILIKE '%charg%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])charg', 'i')) GROUP BY "ScopeName" ORDER BY cnt DESC LIMIT 20;
