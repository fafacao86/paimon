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

package org.apache.paimon.spark.commands

import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.schema.SparkSystemColumns.ROW_KIND_COL
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.PrimaryKeyTableUtils.validatePKUpsertDeletable
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowKind
import org.apache.paimon.deletionvectors.{Bitmap64DeletionVector, BitmapDeletionVector}
import org.apache.paimon.io.FileIndexEvaluator
import org.apache.paimon.utils.DataFilePathFactories
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult
import org.apache.paimon.table.source.DataSplit
import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.PaimonUtils.createDataset
import org.apache.spark.sql.catalyst.expressions.{Expression, Not}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, SupportsSubquery}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.lit

import scala.collection.JavaConverters._
import scala.collection.convert.ImplicitConversions.`collection AsScalaIterable`

case class DeleteFromPaimonTableCommand(
    relation: DataSourceV2Relation,
    override val table: FileStoreTable,
    condition: Expression)
  extends PaimonRowLevelCommand
  with ExpressionHelper
  with SupportsSubquery {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val commitMessages = if (usePKUpsertDelete()) {
      performPrimaryKeyDelete(sparkSession)
    } else {
      performNonPrimaryKeyDelete(sparkSession)
    }
    writer.commit(commitMessages)
    Seq.empty[Row]
  }

  private def usePKUpsertDelete(): Boolean = {
    try {
      validatePKUpsertDeletable(table)
      true
    } catch {
      case _: UnsupportedOperationException => false
    }
  }

  private def isFileIndexFastPathEnabled: Boolean = {
    // Check environment variable ENABLE_FAST_DELETE=true
    val envVar = sys.env.get("ENABLE_FAST_DELETE")
    val enabled = envVar.exists(_.toLowerCase == "true")
    
    if (enabled) {
      println("[PK DELETE FAST PATH] Fast path enabled via environment variable ENABLE_FAST_DELETE=true")
    }
    
    enabled
  }

  private def canUseFileIndexFastPath: Boolean = {
    // Must be PK table with DV enabled
    if (table.primaryKeys().isEmpty || !table.coreOptions().deletionVectorsEnabled()) {
      println(s"[PK DELETE FAST PATH] Guard failed: PK table=${table.primaryKeys().nonEmpty}, DV enabled=${table.coreOptions().deletionVectorsEnabled()}")
      return false
    }

    // Check if condition is a simple predicate on indexed columns
    val paimonPredicate = convertConditionToPaimonPredicate(
      condition,
      relation.output,
      rowType,
      ignorePartialFailure = false)

    if (paimonPredicate.isEmpty) {
      println(s"[PK DELETE FAST PATH] Guard failed: cannot convert condition to Paimon predicate")
      return false
    }

    // Check if the predicate can be handled by file index
    val canUse = canPredicateUseFileIndex(paimonPredicate.get)
    println(s"[PK DELETE FAST PATH] Guard result: canUseFileIndex=$canUse for predicate: ${paimonPredicate.get}")
    canUse
  }

  private def canPredicateUseFileIndex(
      predicate: org.apache.paimon.predicate.Predicate): Boolean = {
    predicate match {
      case leaf: org.apache.paimon.predicate.LeafPredicate =>
        val fieldRefOpt = leaf.fieldRefOptional()
        if (!fieldRefOpt.isPresent) {
          return false
        }
        val fieldRef = fieldRefOpt.get()
        val fieldName = fieldRef.name()
        val function = leaf.function()

        val supportedFunction =
          function.isInstanceOf[org.apache.paimon.predicate.Equal] ||
            function.isInstanceOf[org.apache.paimon.predicate.In] ||
            function.isInstanceOf[org.apache.paimon.predicate.LessThan] ||
            function.isInstanceOf[org.apache.paimon.predicate.LessOrEqual] ||
            function.isInstanceOf[org.apache.paimon.predicate.GreaterThan] ||
            function.isInstanceOf[org.apache.paimon.predicate.GreaterOrEqual]

        supportedFunction && hasFileIndexForColumn(fieldName)

      case _ =>
        //先不支持complex的predicate
        false
    }
  }

  private def hasFileIndexForColumn(columnName: String): Boolean = {
    val fileIndexOptions = table.coreOptions().indexColumnsOptions()

    // FileIndexOptions stores a map: Column -> Map[indexType -> Options]
    // Here we just check whether there is any index type "bitmap" or "range-bitmap"
    // configured for the given top-level column.
    fileIndexOptions.entrySet().asScala.exists { entry =>
      val column = entry.getKey
      val indexTypeOptions = entry.getValue
      column.getColumnName == columnName &&
      (indexTypeOptions.containsKey("bitmap") || indexTypeOptions.containsKey("range-bitmap"))
    }
  }

  private def performPrimaryKeyDelete(sparkSession: SparkSession): Seq[CommitMessage] = {
    // Try fast path using file index for PK tables with DV enabled (PoC feature)
    // Check feature flag (environment variable ENABLE_FAST_DELETE=true) and predicate/index support
    if (isFileIndexFastPathEnabled && canUseFileIndexFastPath) {
      try {
        val fastPathResult = performPrimaryKeyDeleteUsingFileIndex(sparkSession)
        if (fastPathResult.isDefined) {
          println(s"[PK DELETE FAST PATH] SUCCESS - Used file index fast path for delete condition: $condition")
          return fastPathResult.get
        }
        // Fall back to original path if fast path cannot handle the case
        println(s"[PK DELETE FAST PATH] Fast path returned None, falling back to scan+delete")
      } catch {
        case e: Exception =>
          // Log and fall back to original path for safety
          println(s"[PK DELETE FAST PATH] Failed, falling back to scan+delete: ${e.getMessage}")
          e.printStackTrace()
      }
    }

    // Original path: scan + filter + write DELETE records
    println(s"[PK DELETE FAST PATH] Using original scan+delete path for condition: $condition")
    val df = createDataset(sparkSession, Filter(condition, relation))
      .withColumn(ROW_KIND_COL, lit(RowKind.DELETE.toByteValue))
    writer.write(df)
  }

  private def performNonPrimaryKeyDelete(sparkSession: SparkSession): Seq[CommitMessage] = {
    val readSnapshot = table.snapshotManager().latestSnapshot()
    // Step1: the candidate data splits which are filtered by Paimon Predicate.
    val candidateDataSplits = findCandidateDataSplits(condition, relation.output)
    val dataFilePathToMeta = candidateFileMap(candidateDataSplits)

    if (deletionVectorsEnabled) {
      // Step2: collect all the deletion vectors that marks the deleted rows.
      val deletionVectors = collectDeletionVectors(
        candidateDataSplits,
        dataFilePathToMeta,
        condition,
        relation,
        sparkSession)

      // Step3: update the touched deletion vectors and index files
      writer.persistDeletionVectors(deletionVectors, readSnapshot)
    } else {
      // Step2: extract out the exactly files, which must have at least one record to be updated.
      val touchedFilePaths =
        findTouchedFiles(candidateDataSplits, condition, relation, sparkSession)

      // Step3: the smallest range of data files that need to be rewritten.
      val (touchedFiles, newRelation) =
        extractFilesAndCreateNewScan(touchedFilePaths, dataFilePathToMeta, relation)

      // Step4: build a dataframe that contains the unchanged data, and write out them.
      val toRewriteScanRelation = Filter(Not(condition), newRelation)
      var data = createDataset(sparkSession, toRewriteScanRelation)
      if (coreOptions.rowTrackingEnabled()) {
        data = selectWithRowTracking(data)
      }

      // only write new files, should have no compaction
      val addCommitMessage = writer.writeOnly().withRowTracking().write(data)

      // Step5: convert the deleted files that need to be written to commit message.
      val deletedCommitMessage = buildDeletedCommitMessage(touchedFiles)

      addCommitMessage ++ deletedCommitMessage
    }
  }

  private def performPrimaryKeyDeleteUsingFileIndex(
      sparkSession: SparkSession): Option[Seq[CommitMessage]] = {
    println("[PK DELETE FAST PATH] Attempting file index-based delete")

    // Get Paimon predicate
    val paimonPredicate = convertConditionToPaimonPredicate(
      condition,
      relation.output,
      rowType,
      ignorePartialFailure = false)

    if (paimonPredicate.isEmpty) {
      return None
    }

    // Find candidate data splits
    val candidateDataSplits = findCandidateDataSplits(condition, relation.output)
    val dataFilePathToMeta = candidateFileMap(candidateDataSplits)

    // Get snapshot for DV persistence
    val readSnapshot = table.snapshotManager().latestSnapshot()

    try {
      // Build deletion vectors from file index results
      val deletionVectors = buildDeletionVectorsFromFileIndex(
        candidateDataSplits,
        dataFilePathToMeta,
        paimonPredicate.get)

      if (deletionVectors.isEmpty) {
        println("[PK DELETE FAST PATH] No deletion vectors built, falling back")
        return None
      }

      println(s"[PK DELETE FAST PATH] Built ${deletionVectors.size} deletion vectors")

      // Persist deletion vectors
      import sparkSession.implicits._
      val deletionVectorsDs: Dataset[SparkDeletionVector] =
        sparkSession.createDataset(deletionVectors)

      val commitMessages = writer.persistDeletionVectors(deletionVectorsDs, readSnapshot)
      Some(commitMessages)

    } catch {
      case e: Exception =>
        println(s"[PK DELETE FAST PATH] Error: ${e.getMessage}")
        e.printStackTrace()
        None
    }
  }

  private def buildDeletionVectorsFromFileIndex(
      candidateDataSplits: Seq[DataSplit],
      dataFilePathToMeta: Map[String, SparkDataFileMeta],
      predicate: org.apache.paimon.predicate.Predicate): Seq[SparkDeletionVector] = {

    val deletionVectors = scala.collection.mutable.ListBuffer[SparkDeletionVector]()

    // Helper to create DataFilePathFactory per (partition, bucket)
    val pathFactories = new DataFilePathFactories(table.store().pathFactory())

    // Process each data file
    for (split <- candidateDataSplits) {
      for (dataFile <- split.dataFiles().asScala) {
        // Build full file path key consistent with SparkDataFileMeta.filePath()
        val filePath =
          if (dataFile.externalPath().isPresent) {
            dataFile.externalPath().get()
          } else {
            split.bucketPath() + "/" + dataFile.fileName()
          }

        dataFilePathToMeta.get(filePath).foreach { fileMeta =>
          try {
            val dataFilePathFactory =
              pathFactories.get(split.partition(), split.bucket())

            // Load existing DV if any (rows already deleted in previous operations)
            val existingDv: org.apache.paimon.deletionvectors.DeletionVector = try {
              fileMeta.deletionFile
                .map(df => org.apache.paimon.deletionvectors.DeletionVector.read(table.fileIO(), df))
                .orNull
            } catch {
              case e: Exception =>
                println(
                  s"[PK DELETE FAST PATH] Could not read existing DV for $filePath: ${e.getMessage}")
                null
            }

            // Evaluate file index (pass existing DV so result excludes already-deleted rows)
            val fileIndexResult = FileIndexEvaluator.evaluate(
              table.fileIO(),
              table.schema(),
              java.util.Arrays.asList(predicate), // dataFilter
              null, // topN
              null, // limit
              dataFilePathFactory,
              dataFile,
              existingDv
            )

            fileIndexResult match {
              case bitmapResult: BitmapIndexResult =>
                val rowBitmap = bitmapResult.get()
                if (!rowBitmap.isEmpty) {
                  // Create deletion vector: merge existing DV with new positions from predicate
                  val dv = if (table.coreOptions().deletionVectorBitmap64()) {
                    new Bitmap64DeletionVector()
                  } else {
                    new BitmapDeletionVector()
                  }
                  if (existingDv != null) {
                    dv.merge(existingDv)
                  }
                  // Add all positions from file index result (rows matching predicate, still live)
                  val iterator = rowBitmap.iterator()
                  while (iterator.hasNext) {
                    dv.delete(iterator.next().toLong)
                  }

                  // Create SparkDeletionVector
                  val sparkDV = SparkDeletionVector(
                    fileMeta.bucketPath,
                    org.apache.paimon.utils.SerializationUtils
                      .serializeBinaryRow(fileMeta.partition),
                    fileMeta.bucket,
                    filePath,
                    org.apache.paimon.deletionvectors.DeletionVector.serializeToBytes(dv)
                  )

                  deletionVectors += sparkDV
                  println(
                    s"[PK DELETE FAST PATH] Created DV for file $filePath: ${rowBitmap.getCardinality} new rows" +
                      (if (existingDv != null) s", merged with existing DV (card=${existingDv.getCardinality})"
                       else ""))
                }

              case _ =>
                // File index cannot provide bitmap result, skip this file
                println(
                  s"[PK DELETE FAST PATH] File index returned non-bitmap result for $filePath")
            }
          } catch {
            case e: Exception =>
              println(s"[PK DELETE FAST PATH] Error processing file $filePath: ${e.getMessage}")
            // Continue with other files
          }
        }
      }
    }

    deletionVectors.toSeq
  }
}
