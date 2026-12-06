package com.vidhyoday.gyan.jyoti.spark.sutra.day_four

object ShuffleActionExample {

  def main(args: Array[String]): Unit = {
    // Disable info logs
    org.apache.log4j.LogManager.getRootLogger().setLevel(org.apache.log4j.Level.WARN)

    val spark = org.apache.spark.sql.SparkSession.builder()
      .appName("ShuffleActionExample")
      .master("local[2]")
      .config("spark.local.dir", "spark-temp")
      .getOrCreate()

    val rdd = spark.sparkContext.parallelize(1 to 10, 2)
      .map(x => (x % 2, x)) // Create key-value pairs for shuffle

    println("Before shuffle:")
    rdd.collect().foreach(println)

    // This action will trigger a shuffle because of the groupByKey transformation
    val shuffledRdd = rdd.groupByKey()

    println("After shuffle (groupByKey):")
    shuffledRdd.collect().foreach { case (key, values) =>
      println(s"Key: $key, Values: ${values.mkString(",")}")
    }

    Thread.sleep(6000000) // Sleep to allow time to observe the shuffle in Spark UI
    spark.stop()
  }
}
