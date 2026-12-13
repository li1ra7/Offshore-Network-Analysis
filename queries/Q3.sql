WITH expanded AS (
    SELECT
        id,
        LOWER(TRIM(jurisdiction_value)) AS jurisdiction
    FROM vertices_directed
    LATERAL VIEW EXPLODE(jurisdiction) j
        AS jurisdiction_value
    WHERE entity_type = 'Company'
)

SELECT
    jurisdiction,
    COUNT(DISTINCT id) AS company_count
FROM expanded
WHERE jurisdiction IS NOT NULL
    AND jurisdiction <> ''
GROUP BY jurisdiction
ORDER BY company_count DESC, jurisdiction
