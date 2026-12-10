SELECT "SeverityText", count(*) AS cnt FROM hits WHERE ("Body" ILIKE '%charge%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])charge($|[^a-zA-Z0-9])', 'i')) GROUP BY "SeverityText" ORDER BY cnt DESC;
