SELECT
    entity_type,
    COUNT(*) AS entity_count
FROM vertices_directed
GROUP BY entity_type
ORDER BY entity_count DESC, entity_type
