SELECT count(*) FROM hits WHERE ("Body" ILIKE '%tion%' AND regexp_like("Body", 'tion($|[^a-zA-Z0-9])', 'i'));
