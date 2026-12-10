SELECT count(*) FROM hits WHERE ("Body" ILIKE '%conn%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])conn', 'i'));
