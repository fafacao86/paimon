/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.spark.sql

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

class PkDeleteFastPathPoCTest extends PaimonSparkTestBase {

  // Disable Paimon codegen / plugin discovery to avoid classloader NPEs in tests.
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.catalog.paimon.codegen-enabled", "false")
      .set("spark.sql.catalog.paimon.plugin-enabled", "false")
  }

  test("PK Delete Fast Path PoC - Debug Test") {
    println("[POC TEST] Starting PK Delete Fast Path PoC Debug Test")

    withTable("test_table") {
      println("[POC TEST] Creating table with PK, DV, and file index")

      // Create table with PK, DV enabled, file index on the column we'll delete by,
      // and a fixed bucket number to avoid dynamic-bucket write path (which relies on codegen).
      sql(s"""
             |CREATE TABLE test_table (id INT, data INT)
             |TBLPROPERTIES (
             |  'deletion-vectors.enabled' = 'true',
             |  'primary-key' = 'id',
             |  'bucket' = '1',
             |  'file-index.bitmap.columns' = 'data'
             |)
        """.stripMargin)

      println("[POC TEST] Inserting test data")
      // Insert test data - force single file for predictable file index
      sql("INSERT INTO test_table SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 11)")

      // Verify initial data
      println("[POC TEST] Verifying initial data")
      val beforeDeleteData = sql("SELECT * FROM test_table ORDER BY id").collect()
      println(s"[POC TEST] Table data BEFORE deletion (${beforeDeleteData.length} rows):")
      beforeDeleteData.foreach(row => println(s"  [POC TEST]   Row: id=${row.getInt(0)}, data=${row.getInt(1)}"))
      
      checkAnswer(
        sql("SELECT * FROM test_table ORDER BY id"),
        (1 to 10).map(i => Row(i, i))
      )

      // Enable the fast path PoC feature via environment variable
      // Note: Environment variables must be set before JVM starts (can't change at runtime)
      // For tests, try to set it via reflection (may not work on all JVMs)
      val originalEnv = sys.env.get("ENABLE_FAST_DELETE")
      var envVarSet = false
      try {
        // Try to set environment variable via reflection (workaround for tests)
        // In production, set: export ENABLE_FAST_DELETE=true before running Spark
        val env = System.getenv()
        val field = env.getClass.getDeclaredField("m")
        field.setAccessible(true)
        val map = field.get(env).asInstanceOf[java.util.Map[String, String]]
        map.put("ENABLE_FAST_DELETE", "true")
        envVarSet = true
        println("[POC TEST] Fast path enabled via environment variable ENABLE_FAST_DELETE=true (set via reflection)")
      } catch {
        case _: Exception =>
          // Reflection failed - check if env var is already set
          if (sys.env.get("ENABLE_FAST_DELETE").exists(_.toLowerCase == "true")) {
            envVarSet = true
            println("[POC TEST] Fast path enabled via environment variable ENABLE_FAST_DELETE=true (already set)")
          } else {
            println("[POC TEST] WARNING: Could not set ENABLE_FAST_DELETE=true. Set it before running: export ENABLE_FAST_DELETE=true")
            println("[POC TEST] Skipping fast path test - will use original scan+delete path")
          }
      }
      
      try {
        // First DELETE: Delete row with data = 5
        println("[POC TEST] ===== First DELETE: WHERE data = 5 =====")
        println("[POC TEST] Executing DELETE FROM test_table WHERE data = 5")
        // BREAKPOINT: Set breakpoint here to debug the delete operation
        sql("DELETE FROM test_table WHERE data = 5")

        println("[POC TEST] First delete completed, verifying results")

        // Print table data after first deletion
        val afterFirstDeleteData = sql("SELECT * FROM test_table ORDER BY id").collect()
        println(s"[POC TEST] Table data AFTER first deletion (${afterFirstDeleteData.length} rows):")
        afterFirstDeleteData.foreach(row => println(s"  [POC TEST]   Row: id=${row.getInt(0)}, data=${row.getInt(1)}"))

        // Verify the first delete worked
        checkAnswer(
          sql("SELECT * FROM test_table ORDER BY id"),
          (1 to 10).filter(_ != 5).map(i => Row(i, i))
        )

        println("[POC TEST] First deletion verified successfully")

        // Second DELETE: Delete row with data = 3 (tests existing DV handling)
        println("[POC TEST] ===== Second DELETE: WHERE data = 3 (testing existing DV merge) =====")
        println("[POC TEST] Executing DELETE FROM test_table WHERE data = 3")
        sql("DELETE FROM test_table WHERE data = 3")

        println("[POC TEST] Second delete completed, verifying results")

        // Print table data after second deletion
        val afterSecondDeleteData = sql("SELECT * FROM test_table ORDER BY id").collect()
        println(s"[POC TEST] Table data AFTER second deletion (${afterSecondDeleteData.length} rows):")
        afterSecondDeleteData.foreach(row => println(s"  [POC TEST]   Row: id=${row.getInt(0)}, data=${row.getInt(1)}"))

        // Verify both deletes worked (rows 3 and 5 should be gone)
        val expectedRows = (1 to 10).filter(x => x != 3 && x != 5).map(i => Row(i, i))
        checkAnswer(
          sql("SELECT * FROM test_table ORDER BY id"),
          expectedRows
        )

        println("[POC TEST] Both deletions verified successfully - existing DV handling works!")

        // Additional verification
        val table = loadTable("test_table")
        val latestSnapshot = table.latestSnapshot().get()
        println(
          s"[POC TEST] Final snapshot ID: ${latestSnapshot.id}, Kind: ${latestSnapshot.commitKind}")

      } catch {
        case e: Exception =>
          println(s"[POC TEST] Test failed with exception: ${e.getMessage}")
          e.printStackTrace()
          throw e
      } finally {
        // Restore original environment variable if we set it via reflection
        if (envVarSet && originalEnv.isEmpty) {
          try {
            val env = System.getenv()
            val field = env.getClass.getDeclaredField("m")
            field.setAccessible(true)
            val map = field.get(env).asInstanceOf[java.util.Map[String, String]]
            originalEnv match {
              case Some(value) => map.put("ENABLE_FAST_DELETE", value)
              case None => map.remove("ENABLE_FAST_DELETE")
            }
            println("[POC TEST] Restored original environment variable")
          } catch {
            case _: Exception => // Ignore cleanup errors
          }
        }
      }
    }

    println("[POC TEST] Test completed")
  }
}
