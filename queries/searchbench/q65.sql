SELECT date_trunc('minute', "Timestamp") AS minute, count(*) AS cnt FROM hits WHERE ("Body" ILIKE '%error%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])error($|[^a-zA-Z0-9])', 'i')) GROUP BY minute;
