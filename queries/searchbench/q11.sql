SELECT count(*) FROM hits WHERE ("Body" ILIKE '%failed%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])failed([^a-zA-Z0-9]+)to([^a-zA-Z0-9]+)place([^a-zA-Z0-9]+)order($|[^a-zA-Z0-9])', 'i'));
