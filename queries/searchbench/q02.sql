SELECT count(*) FROM hits WHERE ("Body" ILIKE '%payment%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])payment($|[^a-zA-Z0-9])', 'i'));
