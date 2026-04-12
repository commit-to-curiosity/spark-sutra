package com.vidhyoday.gyan.jyoti.spark.sutra.day_three

import org.apache.spark.sql.SparkSession

object DriverVsExecutorMemoryExperiment {

  private def printMemoryUsage(stage: String): Unit = {
    val runtime = Runtime.getRuntime
    val used = (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024)
    println(s"[$stage] Used Memory: ${used} MB")
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DriverVsExecutorMemoryExperiment")
      .master("local[2]")   // 2 executor threads
      .getOrCreate()

    println("===== DRIVER START =====")
    println("Running on thread: " + Thread.currentThread().getName)
    printMemoryUsage("Before largeList creation")
    Thread.sleep(5000)

    // 🚨 STEP 1: Create large Scala collection
    val largeList = (1 to 5_000_000).toList

    printMemoryUsage("After largeList creation")
    Thread.sleep(5000)

    println("largeList size: " + largeList.size)

    // 🚨 STEP 2: Parallelize
    val rdd = spark.sparkContext.parallelize(largeList, 4)

    printMemoryUsage("After parallelize (still driver memory)")
    Thread.sleep(5000)

    println("RDD partitions: " + rdd.getNumPartitions)

    // 🚨 STEP 3: Force execution on executors
    val result = rdd.map { x =>
//      println(s"Running on executor thread: ${Thread.currentThread().getName}")
      x * 2
    }.count()

    println("Count result: " + result)

    printMemoryUsage("After action")
    Thread.sleep(5000)

    spark.stop()
  }
}

selected verse of jawahalal Nehru's "Tryst with Destiny" speech:
  v s nypole
india is the only once country which weakens nationalist

