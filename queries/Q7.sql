WITH incidents AS (

    SELECT
        src AS id,
        relationship_type
    FROM edges_directed

    UNION ALL

    SELECT
        dst AS id,
        relationship_type
    FROM edges_directed

),

diversity AS (

    SELECT
        id,
        COUNT(DISTINCT relationship_type)
            AS distinct_relationship_types,

        COUNT(*) AS total_relationships,

        SORT_ARRAY(COLLECT_SET(relationship_type))
            AS relationship_types

    FROM incidents

    GROUP BY id

    HAVING COUNT(DISTINCT relationship_type) > 1

)

SELECT
    d.id,
    v.name,
    v.entity_type,
    d.distinct_relationship_types,
    d.total_relationships,
    d.relationship_types

FROM diversity d

INNER JOIN vertices_directed v
    ON d.id = v.id

ORDER BY
    d.distinct_relationship_types DESC,
    d.total_relationships DESC,
    d.id

LIMIT 100
