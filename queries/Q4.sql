WITH expanded AS (
    SELECT
        relationship_id,
        TRIM(publisher_value) AS leak_source
    FROM edges_directed
    LATERAL VIEW EXPLODE(publisher) p
        AS publisher_value
)

SELECT
    leak_source,
    COUNT(DISTINCT relationship_id) AS relationship_count
FROM expanded
WHERE leak_source IS NOT NULL
    AND leak_source <> ''
GROUP BY leak_source
ORDER BY relationship_count DESC, leak_source
