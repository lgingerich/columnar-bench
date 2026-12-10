SELECT count(*) FROM hits WHERE ("Body" ILIKE '%charg%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])charg', 'i'));
