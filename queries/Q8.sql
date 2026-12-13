WITH expanded AS (

    SELECT
        id,
        LOWER(TRIM(jurisdiction_value)) AS jurisdiction

    FROM vertices_directed

    LATERAL VIEW EXPLODE(jurisdiction) j
        AS jurisdiction_value

    WHERE entity_type = 'Company'

),

companies AS (

    SELECT DISTINCT
        id,
        jurisdiction

    FROM expanded

    WHERE jurisdiction IS NOT NULL
        AND jurisdiction <> ''

)

SELECT

    s.jurisdiction AS source_jurisdiction,

    d.jurisdiction AS destination_jurisdiction,

    CASE
        WHEN s.jurisdiction = d.jurisdiction
        THEN 'Within jurisdiction'
        ELSE 'Cross jurisdiction'
    END AS connection_type,

    COUNT(DISTINCT e.relationship_id)
        AS relationship_count

FROM edges_directed e

INNER JOIN companies s
    ON e.src = s.id

INNER JOIN companies d
    ON e.dst = d.id

GROUP BY
    s.jurisdiction,
    d.jurisdiction

ORDER BY
    relationship_count DESC,
    source_jurisdiction,
    destination_jurisdiction
