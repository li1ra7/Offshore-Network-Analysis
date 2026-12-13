SELECT
    relationship_type,
    COUNT(*) AS relationship_count
FROM edges_directed
GROUP BY relationship_type
ORDER BY relationship_count DESC,
         relationship_type
