import org.apache.spark.graphx._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object SahlPayGraphX {

  def run(spark: SparkSession): Unit = {

    import spark.implicits._

    spark.sparkContext.setLogLevel("ERROR")

    val base = "s3a://lake/gold/graph_tables/"

    val verticesDF = spark.read.parquet(
      base + "vertices/"
    ).filter($"vertex_type" === "WALLET")

    val edgesDF = spark.read.parquet(
      base + "edges/"
    ).filter($"relation" === "TRANSFERS_TO")

    val srcIds = verticesDF.select(
      $"id".as("src"),
      $"vertex_id".as("src_id")
    )

    val dstIds = verticesDF.select(
      $"id".as("dst"),
      $"vertex_id".as("dst_id")
    )

    val numericEdges = edgesDF
      .join(srcIds, Seq("src"))
      .join(dstIds, Seq("dst"))

    val verticesRDD = verticesDF.select(
      "vertex_id", "id"
    ).rdd.map(row =>
      (row.getLong(0), row.getString(1))
    )

    val edgesRDD = numericEdges.select(
      "src_id", "dst_id", "transaction_count"
    ).rdd.map(row =>
      Edge(
        row.getLong(0),
        row.getLong(1),
        row.getLong(2)
      )
    )

    val graph = Graph(verticesRDD, edgesRDD).cache()

    println("GRAPHX - TRANSFER GRAPH")
    println(s"Vertices: ${graph.vertices.count()}")
    println(s"Edges: ${graph.edges.count()}")

    // 1. Degrees

    val startDegrees = System.nanoTime()

    val degrees = graph.degrees.cache()
    val degreeCount = degrees.count()

    val degreesTime =
      (System.nanoTime() - startDegrees) / 1e9

    println(s"Wallets with degrees: $degreeCount")
    println(s"GraphX degrees time: $degreesTime seconds")

    val graphxDegrees = degrees
      .toDF("vertex_id", "graphx_degree")
      .join(verticesDF.select("vertex_id", "id"), Seq("vertex_id"))
      .select("id", "graphx_degree")

    graphxDegrees.orderBy(
      desc("graphx_degree")
    ).show(15, false)

    // 2. Compare with GraphFrames

    val graphframesDegrees = spark.read.parquet(
      base + "graphframes_degrees/"
    ).withColumnRenamed("degree", "graphframes_degree")

    val comparison = graphxDegrees.join(
      graphframesDegrees,
      Seq("id"),
      "full_outer"
    ).na.fill(0, Seq(
      "graphx_degree",
      "graphframes_degree"
    ))

    val differences = comparison.filter(
      $"graphx_degree" =!= $"graphframes_degree"
    ).count()

    println(s"Degree differences: $differences")

    comparison.orderBy(
      desc("graphx_degree")
    ).show(15, false)

    comparison.write.mode("overwrite").parquet(
      base + "degree_comparison/"
    )

    // 3. Connected components

    val startCC = System.nanoTime()

    val components = graph.connectedComponents()
      .vertices.toDF("vertex_id", "component")
      .cache()

    components.count()

    println(
      s"Connected components time: ${(System.nanoTime() - startCC) / 1e9} seconds"
    )

    val componentSizes = components
      .groupBy("component").count()
      .withColumnRenamed("count", "component_size")

    println(s"Number of components: ${componentSizes.count()}")

    componentSizes.orderBy(
      desc("component_size")
    ).show(10, false)

    components.join(
      verticesDF.select("vertex_id", "id"),
      Seq("vertex_id")
    ).filter(
      $"id".startsWith("W-RING-") ||
      $"id" === "W-COLLECTOR-001"
    ).show(false)

    // Flag large components for review

    val largeComponents = componentSizes.filter(
      $"component_size" >= 100
    ).select(
      $"component".cast("string").as("subject_id"),
      $"component_size".cast("long").as("metric"),
      lit("At least 100 connected wallets").as("detail"),
      lit(null).cast("boolean").as("is_injected")
    )

    largeComponents.write.mode("overwrite").parquet(
      "s3a://lake/gold/graph_analysis/anomaly_type=LARGE_COMPONENT/"
    )

    // 4. PageRank

    val startPR = System.nanoTime()

    val ranks = graph.pageRank(0.001)
      .vertices.toDF("vertex_id", "pagerank")
      .cache()

    ranks.count()

    println(
      s"PageRank time: ${(System.nanoTime() - startPR) / 1e9} seconds"
    )

    val rankedWallets = ranks.join(
      verticesDF.select("vertex_id", "id"),
      Seq("vertex_id")
    )

    rankedWallets.orderBy(
      desc("pagerank")
    ).show(15, false)

    rankedWallets.write.mode("overwrite").parquet(
      base + "graphx_pagerank/"
    )

    componentSizes.write.mode("overwrite").parquet(
      base + "graphx_components/"
    )

    graphxDegrees.write.mode("overwrite").parquet(
      base + "graphx_degrees/"
    )

    println("GRAPHX ANALYSIS COMPLETED")

    graph.unpersist()
  }
}

SahlPayGraphX.run(spark)
