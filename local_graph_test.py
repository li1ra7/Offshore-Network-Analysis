import sys
import os
from pyspark.sql import SparkSession
from graphframes import GraphFrame

os.environ["PYSPARK_PYTHON"] = sys.executable

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("OffshoreGraphTestV2")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.python.worker.reuse", "false")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.jars.packages", "io.graphframes:graphframes-spark4_2.13:0.10.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("RUNNING TEST VERSION 2", flush=True)
print("Python executable:", sys.executable, flush=True)
print("Spark version:", spark.version, flush=True)

vertices = spark.sql("""
SELECT * FROM VALUES
('A'), ('B'), ('C'), ('D')
AS vertices(id)
""")

edges = spark.sql("""
SELECT * FROM VALUES
('A', 'B'), ('B', 'C'), ('C', 'A'), ('D', 'A')
AS edges(src, dst)
""")

graph = GraphFrame(vertices, edges)

print("Vertices:", graph.vertices.count(), flush=True)
print("Edges:", graph.edges.count(), flush=True)

print("Degree analysis:", flush=True)
graph.degrees.orderBy("id").show()

print("PageRank analysis:", flush=True)
graph.pageRank(resetProbability=0.15, maxIter=5).vertices.orderBy("id").show()

print("PASS: GraphFrames execution successful", flush=True)

spark.stop()
