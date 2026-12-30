/*
 * Copyright © 2017 The Archives Unleashed Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.archivesunleashed.app

import java.io.{File, FileInputStream}

import io.archivesunleashed.{ArchiveSource, RecordLoader}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.IOUtils
import org.apache.log4j.Logger
import org.apache.spark.sql.{Dataset, Row}
import org.apache.spark.{SparkConf, SparkContext}
import org.rogach.scallop.exceptions.ScallopException
import org.rogach.scallop.ScallopConf

/* Usage:
 *
 * PATH_TO_SPARK
 *   --class io.archivesunleashed.app.CommandLinAppRunner
 *   PATH_TO_AUT_JAR
 *   --extractor EXTRACTOR
 *   --input INPUT_FILE ...
 *   --output OUTPUT_DIRECTORY
 *   [--output-format FORMAT]
 *   [--split]
 *   [--partiton]
 *
 * where EXTRACTOR is one of
 * AudioInformationExtractor, DomainFrequencyExtractor, DomainGraphExtractor,
 * ImageGraphExtractor, ImageInformationExtractor, PDFInformationExtractor,
 * PlainTextExtractor, PresentationProgramInformationExtractor,
 * SpreadsheetInformationExtractor, VideoInformationExtractor,
 * WebGraphExtractor, WebPagesExtractor, or WordProcessorInformationExtractor.
 *
 * INPUT_FILE is a list of input files separated by space (or path containing wildcard)
 * OUTPUT_DIRECTORY is the directory to put result in
 *
 * Both can be on any Hadoop filesystem, such as hdfs:// or s3a:// (for s3a://, add
 * --packages org.apache.hadoop:hadoop-aws:<Spark's Hadoop version>, and pass credentials as
 * --conf spark.hadoop.fs.s3a.* options). INPUT_FILE can also be an s3:// path; see
 * io.archivesunleashed.ArchiveSource.
 *
 * FORMAT is meant to work with DomainGraphExtractor
 * Four supported options are csv (default), and gexf, graphml as
 * additional options for DomainGraphExtractor.
 *
 * If --split is present, the program will put results for each input file in its own folder.
 * Otherwise they will be merged.
 *
 * If --partition N is present, the program will partition the DataFrame according
 * to N before writing results. Otherwise, the partition is left as is.
 */

/**
 * Construct a Scallop option reader from command line argument string list.
 *
 * @param args
 *   list of command line arguments passed as is from argv
 */
class CmdAppConf(args: Seq[String]) extends ScallopConf(args) {

  /**
   * Register callbacks when Scallop detects errors. Useful in unit tests.
   *
   * @param e
   *   exception that Scallop throws
   */
  // scalastyle:off regex
  override def onError(e: Throwable): Unit =
    e match {
      case ScallopException(message) =>
        println(message)
        throw new IllegalArgumentException()
      case other: Any => throw other
    }
  // scalastyle:on regex

  mainOptions = Seq(input, output)
  var extractor = opt[String](descr = "extractor", required = true)
  val input = opt[List[String]](descr = "input file path", required = true)
  val output = opt[String](descr = "output directory path", required = true)
  val outputFormat =
    opt[String](descr = "output format for DomainGraphExtractor, one of csv, gexf, or graphml")
  val split = opt[Boolean]()
  val partition = opt[Int]()
  verify()
}

/**
 * Main application that parse command line arguments and invoke appropriate extractor.
 *
 * @param conf
 *   Scallop option reader constructed with class CmdAppConf
 */
class CommandLineApp(conf: CmdAppConf) {
  private val logger = Logger.getLogger(getClass().getName())
  private val configuration = conf
  private var saveTarget = ""
  private var sparkCtx: Option[SparkContext] = None

  /**
   * The Hadoop configuration that input and output paths are resolved with. Before the Spark
   * context exists, it is built from the Spark configuration, so `spark.hadoop.` options passed
   * to spark-submit (such as `spark.hadoop.fs.s3a.access.key`) apply to the argument checks too.
   */
  private def hadoopConf: Configuration =
    sparkCtx.map(_.hadoopConfiguration).getOrElse {
      val conf = new Configuration()
      val prefix = "spark.hadoop."
      new SparkConf().getAllWithPrefix(prefix).foreach { case (k, v) => conf.set(k, v) }
      conf
    }

  /**
   * Maps extractor type string to DataFrame Extractors.
   *
   * Each closure takes a list of file names to be extracted, loads them using RecordLoader,
   * performs the extraction, and saves results to file by calling save method of CommandLineApp
   * class. Closures return nothing.
   */
  private val extractors = Map[String, List[String] => Any](
    "AudioInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).audio()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).audio())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(AudioInformationExtractor(df))
        } else {
          saveCsv(AudioInformationExtractor(df))
        }
      }),
    "DomainFrequencyExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).webpages()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).webpages())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(DomainFrequencyExtractor(df))
        } else {
          saveCsv(DomainFrequencyExtractor(df))
        }
      }),
    "DomainGraphExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).webgraph()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).webgraph())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "gexf") {
          val rows = DomainGraphExtractor(df).collect()
          saveGraphFile("GEXF.gexf")(WriteGEXF(rows, _))
        } else if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(DomainGraphExtractor(df))
        } else if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "graphml") {
          val rows = DomainGraphExtractor(df).collect()
          saveGraphFile("GRAPHML.graphml")(WriteGraphML(rows, _))
        } else {
          saveCsv(DomainGraphExtractor(df))
        }
      }),
    "ImageInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).images()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).images())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(ImageInformationExtractor(df))
        } else {
          saveCsv(ImageInformationExtractor(df))
        }
      }),
    "ImageGraphExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).imagegraph()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).imagegraph())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(ImageGraphExtractor(df))
        } else {
          saveCsv(ImageGraphExtractor(df))
        }
      }),
    "PDFInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).pdfs()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).pdfs())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(PDFInformationExtractor(df))
        } else {
          saveCsv(PDFInformationExtractor(df))
        }
      }),
    "PlainTextExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).all()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).all())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(PlainTextExtractor(df))
        } else {
          saveCsv(PlainTextExtractor(df))
        }
      }),
    "PresentationProgramInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .presentationProgramFiles()
        inputFiles.tail foreach { f =>
          df = df.union(
            RecordLoader
              .loadArchives(f, sparkCtx.get)
              .presentationProgramFiles())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(PresentationProgramInformationExtractor(df))
        } else {
          saveCsv(PresentationProgramInformationExtractor(df))
        }
      }),
    "SpreadsheetInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .spreadsheets()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).spreadsheets())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(SpreadsheetInformationExtractor(df))
        } else {
          saveCsv(SpreadsheetInformationExtractor(df))
        }
      }),
    "VideoInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).videos()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).videos())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(VideoInformationExtractor(df))
        } else {
          saveCsv(VideoInformationExtractor(df))
        }
      }),
    "WebGraphExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).webgraph()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).webgraph())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(WebGraphExtractor(df))
        } else {
          saveCsv(WebGraphExtractor(df))
        }
      }),
    "WebPagesExtractor" ->
      ((inputFiles: List[String]) => {
        var df =
          RecordLoader.loadArchives(inputFiles.head, sparkCtx.get).webpages()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).webpages())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(WebPagesExtractor(df))
        } else {
          saveCsv(WebPagesExtractor(df))
        }
      }),
    "WordProcessorInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .wordProcessorFiles()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).wordProcessorFiles())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(WordProcessorInformationExtractor(df))
        } else {
          saveCsv(WordProcessorInformationExtractor(df))
        }
      }),
    "CssInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .css()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).css())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(CssInformationExtractor(df))
        } else {
          saveCsv(CssInformationExtractor(df))
        }
      }),
    "HtmlInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .html()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).html())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(HtmlInformationExtractor(df))
        } else {
          saveCsv(HtmlInformationExtractor(df))
        }
      }),
    "JsInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .js()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).js())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(JsInformationExtractor(df))
        } else {
          saveCsv(JsInformationExtractor(df))
        }
      }),
    "JsonInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .json()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).json())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(JsonInformationExtractor(df))
        } else {
          saveCsv(JsonInformationExtractor(df))
        }
      }),
    "PlainTextInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .plainText()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).plainText())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(PlainTextInformationExtractor(df))
        } else {
          saveCsv(PlainTextInformationExtractor(df))
        }
      }),
    "XmlInformationExtractor" ->
      ((inputFiles: List[String]) => {
        var df = RecordLoader
          .loadArchives(inputFiles.head, sparkCtx.get)
          .xml()
        inputFiles.tail foreach { f =>
          df = df.union(RecordLoader.loadArchives(f, sparkCtx.get).xml())
        }
        if (!configuration.outputFormat.isEmpty && configuration
            .outputFormat() == "parquet") {
          saveParquet(XmlInformationExtractor(df))
        } else {
          saveCsv(XmlInformationExtractor(df))
        }
      }))

  /**
   * Routine for saving Dataset obtained from querying DataFrames to CSV. Files may be merged
   * according to options specified in 'partition' setting.
   *
   * @param d
   *   generic dataset obtained from querying DataFrame
   * @return
   *   Unit
   */
  def saveCsv(d: Dataset[Row]): Unit = {
    if (!configuration.partition.isEmpty) {
      d.coalesce(configuration.partition())
        .write
        .option("timestampFormat", "yyyy/MM/dd HH:mm:ss ZZ")
        .format("csv")
        .option("header", "true")
        .option("escape", "\"")
        .option("encoding", "utf-8")
        .save(saveTarget)
    } else {
      d.write
        .option("timestampFormat", "yyyy/MM/dd HH:mm:ss ZZ")
        .format("csv")
        .option("escape", "\"")
        .option("encoding", "utf-8")
        .save(saveTarget)
    }
  }

  /**
   * Saves a graph file, written by `write` to a local path, as `fileName` in the output
   * directory. The graph writers only write local files, so for any filesystem the file is
   * written to a temporary local file first, then copied into place.
   *
   * @param fileName
   *   name of the file in the output directory
   * @param write
   *   writes the graph to the local path it is given
   */
  def saveGraphFile(fileName: String)(write: String => Any): Unit = {
    val target = new Path(saveTarget)
    val fs = target.getFileSystem(hadoopConf)
    val local = File.createTempFile("aut-", "-" + fileName)
    try {
      write(local.getPath)
      fs.mkdirs(target)
      // Streamed rather than fs.copyFromLocalFile, which S3A (Hadoop 3.3) fails on for a
      // single file with "Cannot get relative path for URI".
      val in = new FileInputStream(local)
      try {
        val out = fs.create(new Path(target, fileName), true)
        try IOUtils.copyBytes(in, out, hadoopConf, false)
        finally out.close()
      } finally in.close()
    } finally {
      local.delete()
    }
  }

  /**
   * Routine for saving Dataset obtained from querying DataFrames to Parquet. Files may be merged
   * according to options specified in 'partition' setting.
   *
   * @param d
   *   generic dataset obtained from querying DataFrame
   * @return
   *   Unit
   */
  def saveParquet(d: Dataset[Row]): Unit = {
    if (!configuration.partition.isEmpty) {
      d.coalesce(configuration.partition())
        .write
        .option("timestampFormat", "yyyy/MM/dd HH:mm:ss ZZ")
        .parquet(saveTarget)
    } else {
      d.write
        .option("timestampFormat", "yyyy/MM/dd HH:mm:ss ZZ")
        .parquet(saveTarget)
    }
  }

  /**
   * Verify the validity of command line arguments regarding input and output files.
   *
   * All input files need to exist, and ouput files should not exist, for this to pass. Throws
   * exception if condition is not met.
   * @return
   *   Unit
   * @throws IllegalArgumentException
   *   exception thrown
   */
  def verifyArgumentsOrExit(): Unit = {
    configuration.input() foreach { f =>
      val found =
        try ArchiveSource.exists(f, hadoopConf)
        catch {
          case e: IllegalArgumentException =>
            logger.error(e.getMessage)
            throw e
        }
      if (!found) {
        logger.error(f + " not found")
        throw new IllegalArgumentException()
      }
    }

    val output = configuration.output()
    if (ArchiveSource.isS3(output)) {
      logger.error(
        output + ": s3:// paths can only be read. To write to S3, use an s3a:// path " +
          "and start Spark with --packages org.apache.hadoop:hadoop-aws:<Spark's Hadoop version>")
      throw new IllegalArgumentException()
    }
    val outputPath = new Path(output)
    if (outputPath.getFileSystem(hadoopConf).exists(outputPath)) {
      logger.error(output + " already exists")
      throw new IllegalArgumentException()
    }
  }

  /**
   * Set the app name.
   *
   * @return
   *   String
   */
  def setAppName(): String = {
    "aut - " + configuration.extractor()
  }

  /**
   * Prepare for invoking extractors.
   *
   * @return
   *   Any
   */
  def handler(): Any = {
    if (!(extractors contains configuration.extractor())) {
      logger.error(
        configuration.extractor() + " not supported. " +
          "The following extractors are supported: ")
      extractors foreach { tuple =>
        logger.error(tuple._1)
      }
      throw new IllegalArgumentException()
    }

    val extractFunction: List[String] => Any =
      extractors get configuration.extractor() match {
        case Some(func) => func
        case None =>
          throw new InternalError()
      }

    // Hadoop paths, not java.nio ones, which would turn s3a://bucket/x into s3a:/bucket/x.
    if (!configuration.split.isEmpty && configuration.split()) {
      configuration.input() foreach { f =>
        saveTarget = new Path(new Path(configuration.output()), new Path(f).getName).toString
        extractFunction(List[String](f))
      }
    } else {
      saveTarget = new Path(configuration.output()).toString
      extractFunction(configuration.input())
    }
  }

  /**
   * Process the handler.
   *
   * @return
   *   Any
   */
  def process(): Any = {
    handler()
  }

  /**
   * Set Spark context to be used.
   *
   * @param sc
   *   either a brand new or existing Spark context
   */
  def setSparkContext(sc: SparkContext): Unit = {
    sparkCtx = Some(sc)
  }
}

object CommandLineAppRunner {

  /**
   * Entry point for command line application.
   *
   * @param argv
   *   command line arguments passed by the OS
   */
  def main(argv: Array[String]): Unit = {
    val app = new CommandLineApp(new CmdAppConf(argv))

    try {
      app.verifyArgumentsOrExit()
    } catch {
      case e: IllegalArgumentException => System.exit(1)
      case x: Throwable => throw x
    }

    val appName = app.setAppName()
    val conf = new SparkConf().setAppName(appName)
    conf.set("spark.driver.allowMultipleContexts", "true")
    app.setSparkContext(new SparkContext(conf))
    app.process()
  }

  /**
   * Entry point for testing. Takes an existed spark session to prevent new ones from being
   * created.
   *
   * @param argv
   *   command line arguments (array of strings).
   * @param sc
   *   spark context to be used for this session
   */
  def test(argv: Array[String], sc: SparkContext): Unit = {
    val app = new CommandLineApp(new CmdAppConf(argv))

    app.setSparkContext(sc)
    app.verifyArgumentsOrExit()
    app.process()
  }
}
