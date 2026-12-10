SELECT count(*) FROM hits WHERE ("Body" ILIKE '%place%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])place([^a-zA-Z0-9]+)order($|[^a-zA-Z0-9])', 'i'));
