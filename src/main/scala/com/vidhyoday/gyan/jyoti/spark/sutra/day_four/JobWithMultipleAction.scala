package com.vidhyoday.gyan.jyoti.spark.sutra.day_four

import org.apache.log4j.{Level, LogManager}

object JobWithMultipleAction {

  def main(args: Array[String]): Unit = {

    // Disable info logs
    LogManager.getRootLogger().setLevel(Level.WARN)

    println("This is a Spark job without an action. No transformations will be executed.")
    // Create SparkSession
    val spark = org.apache.spark.sql.SparkSession.builder()
      .appName("JobWithoutAction")
      .master("local[2]")
      .getOrCreate()

    // Create an RDD and apply transformations
    // transformations are lazy, so they won't execute until an action is called.
    val rdd = spark.sparkContext.parallelize(1 to 10)
      .map(x => {
        println(s"Mapping $x")
        x * 2
      })
      .filter(x => {
        println(s"Filtering $x")
        x % 4 == 0
      })

    rdd.count()
    println("Count action completed.")
    rdd.collect()
    println("Collect action completed.")

    // Every time an action is called, the transformations will execute again. So "Mapping" and "Filtering" will print twice.
    // No action is called, so the above transformations will not execute.

    // Stop Spark
    spark.stop()
  }
}
