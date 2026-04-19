package com.vidhyoday.gyan.jyoti.spark.sutra.day_three

import org.apache.spark.TaskContext
import org.apache.spark.SparkEnv
import org.apache.spark.sql.SparkSession
import org.apache.log4j.{Level, LogManager}

object DriverExecutorCode {

  def main(args: Array[String]): Unit = {
    // Disable INFO logs
    LogManager.getRootLogger().setLevel(Level.WARN)

    // Create SparkSession
    // Using local[2] to have 2 executor threads for better demonstration
    // Cores → how many tasks can run simultaneously (capacity - 2)
    val spark = SparkSession.builder()
      .appName("DriverVsExecutor")
      .master("local[2]")
      .getOrCreate()

    println("This runs on DRIVER")

    val data = spark.sparkContext.parallelize(List(1, 2, 3, 4))

    data.map { x =>
      println(s"Processing $x")
      x * 2
    }.collect()

    println(s"[DRIVER] Thread = ${Thread.currentThread().getName}")
    println(s"Spark Version = ${org.apache.spark.SPARK_VERSION}")

    // Second arguments is number of partitions.
    // Partitions → how many tasks are created (work units)
    spark.sparkContext.parallelize(1 to 4, 2)
      .map { x =>
        val executorId = SparkEnv.get.executorId
        val partitionId = TaskContext.get().partitionId()
        val thread = Thread.currentThread().getName

        println(
          s"""
             |Value: $x
             |Executor: $executorId
             |Partition: $partitionId
             |Thread: $thread
       """.stripMargin)

        x
      }
      .collect()


    //Stop Spark
    spark.stop()
  }

}
