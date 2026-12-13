WITH endpoints AS (

    SELECT src AS id
    FROM edges_undirected

    UNION ALL

    SELECT dst AS id
    FROM edges_undirected

),

degrees AS (

    SELECT
        id,
        COUNT(*) AS degree
    FROM endpoints
    GROUP BY id

)

SELECT
    d.id,
    v.name,
    v.entity_type,
    d.degree

FROM degrees d

INNER JOIN vertices_structural v
    ON d.id = v.id

ORDER BY d.degree DESC, d.id

LIMIT 100
