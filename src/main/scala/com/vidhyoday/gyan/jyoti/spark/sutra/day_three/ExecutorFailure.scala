package com.vidhyoday.gyan.jyoti.spark.sutra.day_three

import org.apache.log4j.{Level, LogManager}
import org.apache.spark.sql.SparkSession
import org.apache.spark.TaskContext

object ExecutorFailure {


  def main(args: Array[String]): Unit = {
    // Disable INFO logs
    LogManager.getRootLogger().setLevel(Level.WARN)

    val spark = SparkSession.builder()
      .appName("DriverVsExecutorMemoryExperiment")
      .master("local[4]")   // 2 executor threads
      .getOrCreate()

    // 🚨 STEP 1: Create large Scala collection
    // Created on driver, so it will consume driver memory. Executors won't see this variable at all.
    val largeList = (1 to 5_000_000).toList
    println("largeList size: " + largeList.size)

    // 🚨 STEP 2: Parallelize
    // This creates an RDD, but the data is still on the driver. Executors won't have this data until we perform an action.
    // Very risky to do this with large collections as it can cause OOM on driver. Executors won't help here.
    val rdd = spark.sparkContext.parallelize(largeList, 4)


    println("RDD partitions: " + rdd.getNumPartitions)

    // 🚨 STEP 3: Failure simulation
    val result = rdd.mapPartitionsWithIndex { (idx, iter) =>
      val attempt = TaskContext.get().attemptNumber()
      if (idx == 0 && attempt == 0) {
        throw new RuntimeException("fail only partition 0 first time")
      }
      iter
    }.count()

    println("Count result: " + result)

    spark.stop()
  }

}
