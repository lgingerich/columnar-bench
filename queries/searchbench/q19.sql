SELECT count(*) FROM hits WHERE ("Body" ILIKE '%che%' AND regexp_like("Body", '(^|[^a-zA-Z0-9])c[a-zA-Z0-9]che($|[^a-zA-Z0-9])', 'i'));
