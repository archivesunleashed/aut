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

import org.junit.runner.RunWith
import org.scalatest.FunSuite
import org.scalatest.junit.JUnitRunner

import java.io.File
import scala.sys.process._

/**
 * The fat jar must merge the META-INF/services files of all of Tika's modules. When it kept only
 * one, Tika lost its OLE2 container detector, and legacy .doc/.ppt/.xls files were detected as
 * application/x-tika-msoffice, so wordProcessorFiles(), presentationProgramFiles() and
 * spreadsheets() silently dropped them. Unit tests can't catch this: they run on the unshaded
 * classpath, where every services file is present.
 */
@RunWith(classOf[JUnitRunner])
class TikaServicesIT extends FunSuite {
  test("The fat jar detects legacy Office files") {
    val fatJar = Option(new File("target").listFiles())
      .flatMap(_.find(f => f.getName.matches("aut-.*-fatjar\\.jar")))
    assert(fatJar.isDefined, "fat jar not found in target/ -- run `mvn verify`")

    // The fat jar comes first, so its own merged services files are the ones Tika reads.
    val classpath = Seq(fatJar.get.getPath, "target/test-classes").mkString(File.pathSeparator)
    val cmd = Seq("java", "-cp", classpath, "io.archivesunleashed.it.TikaServicesProbe")
    val output = new StringBuilder
    val exitCode = cmd ! ProcessLogger(line => output.append(line).append("\n"))

    assert(exitCode == 0, s"probe process failed (exit $exitCode):\n$output")
    assert(output.toString.contains("PROBE_doc=application/msword"), output.toString)
    assert(output.toString.contains("PROBE_ppt=application/vnd.ms-powerpoint"), output.toString)
    assert(output.toString.contains("PROBE_xls=application/vnd.ms-excel"), output.toString)
  }
}
