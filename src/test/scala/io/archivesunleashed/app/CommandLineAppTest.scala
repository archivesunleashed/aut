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

package io.archivesunleashed

import java.io.File
import java.lang.IllegalArgumentException
import java.nio.file.{Files, Paths}

import com.google.common.io.Resources
import org.apache.commons.io.FileUtils
import org.apache.spark.{SparkConf, SparkContext}
import org.junit.runner.RunWith
import org.scalatest.junit.JUnitRunner
import org.scalatest.{BeforeAndAfter, FunSuite}

@RunWith(classOf[JUnitRunner])
class CommandLineAppTest extends FunSuite with BeforeAndAfter {
  private val arcPath = Resources.getResource("arc/example.arc.gz").getPath
  private val warcPath = Resources.getResource("warc/example.warc.gz").getPath
  private var outputDir = "_AUTCmdTestOutputDir"
  private val master = "local[4]"
  private val appName = "example-df"
  private val inputOpt = "--input"
  private val outputOpt = "--output"
  private val extractOpt = "--extractor"
  private val plainTextOpt = "PlainTextExtractor"
  private val domainGraphOpt = "DomainGraphExtractor"
  private val imageGraphOpt = "ImageGraphExtractor"
  private val webPagesOpt = "WebPagesExtractor"
  private var sc: SparkContext = _
  private val testSuccessCmds = Array(
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "DomainFrequencyExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "DomainFrequencyExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "DomainFrequencyExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "DomainFrequencyExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, domainGraphOpt),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      domainGraphOpt,
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      domainGraphOpt,
      "--output-format",
      "gexf"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      domainGraphOpt,
      "--output-format",
      "graphml"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      domainGraphOpt,
      "--output-format",
      "parquet"),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, plainTextOpt),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, plainTextOpt, "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      plainTextOpt,
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      plainTextOpt,
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      plainTextOpt,
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      "--partition",
      "1",
      extractOpt,
      plainTextOpt),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, imageGraphOpt),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      imageGraphOpt,
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      imageGraphOpt,
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      imageGraphOpt,
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      imageGraphOpt,
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, webPagesOpt),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, webPagesOpt, "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      webPagesOpt,
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      webPagesOpt,
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      webPagesOpt,
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "AudioInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "AudioInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "AudioInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "AudioInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "AudioInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "ImageInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "ImageInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "ImageInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "ImageInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "ImageInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PDFInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PDFInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PDFInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PDFInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PDFInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PresentationProgramInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PresentationProgramInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PresentationProgramInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PresentationProgramInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PresentationProgramInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "SpreadsheetInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "SpreadsheetInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "SpreadsheetInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "SpreadsheetInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "SpreadsheetInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "VideoInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "VideoInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "VideoInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "VideoInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "VideoInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WordProcessorInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WordProcessorInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WordProcessorInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WordProcessorInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WordProcessorInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, "WebGraphExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WebGraphExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WebGraphExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WebGraphExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "WebGraphExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "CssInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "CssInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "CssInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "CssInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "CssInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "HtmlInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "HtmlInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "HtmlInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "HtmlInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "HtmlInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsonInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsonInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsonInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsonInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "JsonInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PlainTextInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PlainTextInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PlainTextInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PlainTextInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "PlainTextInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "XmlInformationExtractor"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "XmlInformationExtractor",
      "--split"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "XmlInformationExtractor",
      "--partition",
      "1"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "XmlInformationExtractor",
      "--output-format",
      "parquet"),
    Array(
      inputOpt,
      arcPath,
      warcPath,
      outputOpt,
      outputDir,
      extractOpt,
      "XmlInformationExtractor",
      "--output-format",
      "parquet",
      "--partition",
      "1"))

  private val testFailCmds = Array(
    Array(inputOpt, "_abracadabra", outputOpt, outputDir),
    Array(outputOpt, outputDir),
    Array(inputOpt, "_abracadabra"),
    Array(inputOpt, arcPath, warcPath, outputOpt, outputDir, extractOpt, "abracadabra"))

  before {
    val conf = new SparkConf()
      .setMaster(master)
      .setAppName(appName)
      .set(AltSchemeFileSystem.ImplProperty, classOf[AltSchemeFileSystem].getName)
    sc = new SparkContext(conf)
  }

  // A filesystem other than the default one, standing in for s3a:// or hdfs:// (#556).
  private val altOutputDir = new File("target/_AUTCmdAltFsOutputDir").getAbsolutePath
  private def alt(path: String): String = s"${AltSchemeFileSystem.Scheme}://$path"

  test("Command line app reads from and writes to a non-default filesystem") {
    app.CommandLineAppRunner.test(
      Array(
        inputOpt,
        alt(warcPath),
        outputOpt,
        alt(altOutputDir),
        extractOpt,
        "DomainFrequencyExtractor"),
      sc)
    val written = new File(altOutputDir).listFiles().map(_.getName)
    assert(written.contains("_SUCCESS"))
    assert(written.exists(_.endsWith(".csv")))
  }

  test("Command line app accepts a glob input") {
    val glob = new File(warcPath).getParent + "/example.*.warc.gz"
    app.CommandLineAppRunner.test(
      Array(inputOpt, glob, outputOpt, outputDir, extractOpt, "DomainFrequencyExtractor"),
      sc)
    assert(Files.exists(Paths.get(outputDir, "_SUCCESS")))
  }

  test("Command line app splits output on a non-default filesystem") {
    app.CommandLineAppRunner.test(
      Array(
        inputOpt,
        alt(warcPath),
        outputOpt,
        alt(altOutputDir),
        extractOpt,
        "DomainFrequencyExtractor",
        "--split"),
      sc)
    assert(Files.exists(Paths.get(altOutputDir, "example.warc.gz", "_SUCCESS")))
  }

  test("Command line app writes graph files to a non-default filesystem") {
    for ((format, file) <- Seq("gexf" -> "GEXF.gexf", "graphml" -> "GRAPHML.graphml")) {
      app.CommandLineAppRunner.test(
        Array(
          inputOpt,
          warcPath,
          outputOpt,
          alt(altOutputDir),
          extractOpt,
          domainGraphOpt,
          "--output-format",
          format),
        sc)
      val graph = Paths.get(altOutputDir, file)
      assert(Files.size(graph) > 0)
      FileUtils.deleteDirectory(new File(altOutputDir))
    }
  }

  test("Command line app refuses an existing output on a non-default filesystem") {
    Files.createDirectories(Paths.get(altOutputDir))
    assertThrows[IllegalArgumentException] {
      app.CommandLineAppRunner.test(
        Array(inputOpt, warcPath, outputOpt, alt(altOutputDir), extractOpt, plainTextOpt),
        sc)
    }
  }

  test("Command line app refuses a missing input on a non-default filesystem") {
    assertThrows[IllegalArgumentException] {
      app.CommandLineAppRunner.test(
        Array(inputOpt, alt("/_abracadabra"), outputOpt, outputDir, extractOpt, plainTextOpt),
        sc)
    }
    assert(!Files.exists(Paths.get(outputDir)))
  }

  test("Command line app refuses an s3:// output") {
    assertThrows[IllegalArgumentException] {
      app.CommandLineAppRunner.test(
        Array(inputOpt, warcPath, outputOpt, "s3://bucket/out", extractOpt, plainTextOpt),
        sc)
    }
  }

  test("Command line app functionality tests") {
    for { a <- testSuccessCmds } {
      app.CommandLineAppRunner.test(a, sc)
      assert(Files.exists(Paths.get(outputDir)))
      FileUtils.deleteDirectory(new File(outputDir))
    }

    for { a <- testFailCmds } {
      try {
        app.CommandLineAppRunner.test(a, sc)
        assert(false)
      } catch {
        case e: IllegalArgumentException => assert(true)
        case _: Throwable => assert(false)
      } finally {
        assert(!Files.exists(Paths.get(outputDir)))
      }
    }
  }

  test("Command line app refuses to overwrite an existing output directory") {
    Files.createDirectories(Paths.get(outputDir))
    assertThrows[IllegalArgumentException] {
      app.CommandLineAppRunner.test(
        Array(inputOpt, arcPath, outputOpt, outputDir, extractOpt, plainTextOpt),
        sc)
    }
  }

  after {
    if (sc != null) {
      sc.stop()
    }
    if (Files.exists(Paths.get(outputDir))) {
      FileUtils.deleteDirectory(new File(outputDir))
    }
    FileUtils.deleteDirectory(new File(altOutputDir))
  }
}
