SELECT count(*) FROM hits WHERE ("Body" ILIKE '%error%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])error($|[^a-zA-Z0-9])', 'i'));
