SELECT count(*) FROM hits WHERE ("Body" ILIKE '%ord%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])ord', 'i'));
