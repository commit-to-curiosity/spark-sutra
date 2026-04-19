package com.vidhyoday.gyan.jyoti.spark.sutra.day_three

import org.apache.log4j.{Level, LogManager}
import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.sql.SparkSession

object DriverVsExecutorMemoryExperiment {

  private def printMemoryUsage(stage: String): Unit = {
    val runtime = Runtime.getRuntime
    val used = (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024)
    println(s"[$stage] Used Memory: ${used} MB")
  }

  def main(args: Array[String]): Unit = {
    // Disable INFO logs
    LogManager.getRootLogger().setLevel(Level.WARN)

    val spark = SparkSession.builder()
      .appName("DriverVsExecutorMemoryExperiment")
      .master("local[4]")   // 2 executor threads
      .getOrCreate()

    println("===== DRIVER START =====")
    println("Running on thread: " + Thread.currentThread().getName)
    printMemoryUsage("Before largeList creation")
    Thread.sleep(2000)

    // 🚨 STEP 1: Create large Scala collection
    // Created on driver, so it will consume driver memory. Executors won't see this variable at all.
    val largeList = (1 to 5_000_000).toList

    printMemoryUsage("After largeList creation")
    Thread.sleep(2000)

    println("largeList size: " + largeList.size)

    // 🚨 STEP 2: Parallelize
    // This creates an RDD, but the data is still on the driver. Executors won't have this data until we perform an action.
    // Very risky to do this with large collections as it can cause OOM on driver. Executors won't help here.
    val rdd = spark.sparkContext.parallelize(largeList, 4)

    printMemoryUsage("After parallelize (still driver memory)")
    Thread.sleep(2000)

    println("RDD partitions: " + rdd.getNumPartitions)

    // 🚨 STEP 3: Force execution on executors
    // This action will trigger the execution. The data will be sent to executors, and they will process it. Executors will use their own memory to handle this data.
    // Memory will increase because of the data being processed on executors, but driver memory should not increase significantly.
    val result = rdd.map { x =>
      x * 2
    }.count()

    println("Count result: " + result)

    printMemoryUsage("After action")
    Thread.sleep(2000)

    spark.stop()
  }
}

