"""Reusable Spark DataFrame analytical queries."""
from pyspark.sql import functions as F

def q1_dataframe(v):

    return (
        v.groupBy("entity_type")
        .agg(
            F.count("*").alias("entity_count")
        )
        .orderBy(
            F.desc("entity_count"),
            "entity_type"
        )
    )


def q2_dataframe(e):

    return (
        e.groupBy("relationship_type")
        .agg(
            F.count("*").alias("relationship_count")
        )
        .orderBy(
            F.desc("relationship_count"),
            "relationship_type"
        )
    )


def q3_dataframe(v):

    return (
        v.filter(F.col("entity_type") == "Company")

        .select(
            "id",
            F.explode("jurisdiction").alias("jurisdiction")
        )

        .withColumn(
            "jurisdiction",
            F.lower(F.trim(F.col("jurisdiction")))
        )

        .filter(
            F.col("jurisdiction").isNotNull() &
            (F.col("jurisdiction") != "")
        )

        .groupBy("jurisdiction")

        .agg(
            F.countDistinct("id").alias("company_count")
        )

        .orderBy(
            F.desc("company_count"),
            "jurisdiction"
        )
    )


def q4_dataframe(e):

    return (
        e.select(
            "relationship_id",
            F.explode("publisher").alias("leak_source")
        )

        .withColumn(
            "leak_source",
            F.trim(F.col("leak_source"))
        )

        .filter(
            F.col("leak_source").isNotNull() &
            (F.col("leak_source") != "")
        )

        .groupBy("leak_source")

        .agg(
            F.countDistinct("relationship_id")
            .alias("relationship_count")
        )

        .orderBy(
            F.desc("relationship_count"),
            "leak_source"
        )
    )


def q5_dataframe(v, e):

    endpoints = (
        e.select(F.col("src").alias("id"))
        .union(
            e.select(F.col("dst").alias("id"))
        )
    )

    degrees = (
        endpoints.groupBy("id")
        .agg(
            F.count("*").alias("degree")
        )
    )

    return (
        degrees.join(
            v.select("id", "name", "entity_type"),
            on="id",
            how="inner"
        )
        .select(
            "id",
            "name",
            "entity_type",
            "degree"
        )
        .orderBy(
            F.desc("degree"),
            "id"
        )
        .limit(100)
    )


def q6_dataframe(v, e):

    source_vertices = v.select(
        F.col("id").alias("src"),
        F.col("entity_type").alias("source_type")
    )

    destination_vertices = v.select(
        F.col("id").alias("dst"),
        F.col("entity_type").alias("destination_type")
    )

    return (
        e.join(
            source_vertices,
            on="src",
            how="inner"
        )
        .join(
            destination_vertices,
            on="dst",
            how="inner"
        )
        .groupBy(
            "source_type",
            "relationship_type",
            "destination_type"
        )
        .agg(
            F.count("*").alias("relationship_count")
        )
        .orderBy(
            F.desc("relationship_count"),
            "source_type",
            "relationship_type",
            "destination_type"
        )
    )


def q7_dataframe(v, e):

    incidents = (
        e.select(
            F.col("src").alias("id"),
            "relationship_type"
        )
        .union(
            e.select(
                F.col("dst").alias("id"),
                "relationship_type"
            )
        )
    )

    diversity = (
        incidents.groupBy("id")
        .agg(
            F.countDistinct("relationship_type")
            .alias("distinct_relationship_types"),

            F.count("*")
            .alias("total_relationships"),

            F.sort_array(
                F.collect_set("relationship_type")
            ).alias("relationship_types")
        )
        .filter(
            F.col("distinct_relationship_types") > 1
        )
    )

    return (
        diversity.join(
            v.select("id", "name", "entity_type"),
            on="id",
            how="inner"
        )
        .select(
            "id",
            "name",
            "entity_type",
            "distinct_relationship_types",
            "total_relationships",
            "relationship_types"
        )
        .orderBy(
            F.desc("distinct_relationship_types"),
            F.desc("total_relationships"),
            "id"
        )
        .limit(100)
    )


def q8_dataframe(v, e):

    companies = (
        v.filter(F.col("entity_type") == "Company")
        .select(
            "id",
            F.explode("jurisdiction").alias("jurisdiction")
        )
        .withColumn(
            "jurisdiction",
            F.lower(F.trim("jurisdiction"))
        )
        .filter(
            F.col("jurisdiction").isNotNull() &
            (F.col("jurisdiction") != "")
        )
        .dropDuplicates(["id", "jurisdiction"])
    )

    sources = companies.select(
        F.col("id").alias("src"),
        F.col("jurisdiction").alias("source_jurisdiction")
    )

    destinations = companies.select(
        F.col("id").alias("dst"),
        F.col("jurisdiction").alias("destination_jurisdiction")
    )

    return (
        e.join(sources, "src", "inner")
        .join(destinations, "dst", "inner")

        .groupBy(
            "source_jurisdiction",
            "destination_jurisdiction"
        )
        .agg(
            F.countDistinct("relationship_id")
            .alias("relationship_count")
        )
        .withColumn(
            "connection_type",
            F.when(
                F.col("source_jurisdiction") ==
                F.col("destination_jurisdiction"),
                "Within jurisdiction"
            ).otherwise("Cross jurisdiction")
        )
        .select(
            "source_jurisdiction",
            "destination_jurisdiction",
            "connection_type",
            "relationship_count"
        )
        .orderBy(
            F.desc("relationship_count"),
            "source_jurisdiction",
            "destination_jurisdiction"
        )
    )

