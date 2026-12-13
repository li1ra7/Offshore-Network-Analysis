SELECT

    s.entity_type AS source_type,

    e.relationship_type,

    d.entity_type AS destination_type,

    COUNT(*) AS relationship_count

FROM edges_directed e

INNER JOIN vertices_directed s
    ON e.src = s.id

INNER JOIN vertices_directed d
    ON e.dst = d.id

GROUP BY
    s.entity_type,
    e.relationship_type,
    d.entity_type

ORDER BY
    relationship_count DESC,
    source_type,
    relationship_type,
    destination_type
