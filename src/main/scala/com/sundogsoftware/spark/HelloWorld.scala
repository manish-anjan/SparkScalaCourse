package com.sundogsoftware.spark

import org.apache.spark._
import org.apache.log4j._

object HelloWorld {
  def main(args: Array[String]): Unit = {

    Logger.getLogger("org").setLevel(Level.ERROR)

    val sc = new SparkContext("local[*]", "HelloWorld")

    val lines = sc.textFile("data/ml-100k/u.data")
    val numLines = lines.count()

    println("Hello world! The u.data file has " + numLines + " lines.")

    // Read and print CSV in tabular format
    readAndPrintCSV(sc, "data/customer-orders.csv")

    sc.stop()
  }

  private def readAndPrintCSV(sc: SparkContext, filePath: String): Unit = {
    println("\n" + "="*80)
    println(s"CSV Data from: $filePath")
    println("="*80 + "\n")

    val csvData = sc.textFile(filePath)

    // Take all rows and print
    val rows = csvData.collect()

    if (rows.nonEmpty) {
      // Get headers
      val headers = rows(0).split(",")

      // Calculate column widths
      val colWidths = headers.map(_.length).toArray
      for (i <- 1 until rows.length) {
        val cols = rows(i).split(",")
        for (j <- cols.indices) {
          if (j < colWidths.length) {
            colWidths(j) = math.max(colWidths(j), cols(j).length)
          }
        }
      }

      // Print header
      val headerLine = headers.zipWithIndex.map { case (h, i) =>
        String.format("%-" + colWidths(i) + "s", h)
      }.mkString(" | ")
      println(headerLine)
      println("-" * headerLine.length)

      // Print data rows
      for (i <- 1 until rows.length) {
        val cols = rows(i).split(",")
        val dataLine = cols.zipWithIndex.map { case (col, i) =>
          if (i < colWidths.length) String.format("%-" + colWidths(i) + "s", col) else col
        }.mkString(" | ")
        println(dataLine)
      }
    }
    println("\n" + "="*80 + "\n")
  }
}
