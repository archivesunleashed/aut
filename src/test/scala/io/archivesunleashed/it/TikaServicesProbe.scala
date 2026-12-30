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

package io.archivesunleashed.it

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}

import org.apache.poi.poifs.filesystem.POIFSFileSystem

// Forked by TikaServicesIT with the fat jar on the classpath. Detects legacy (OLE2) Office
// containers, which only Tika's POIFSContainerDetector tells apart; it is found through
// META-INF/services, which the fat jar must merge from all of Tika's modules.
object TikaServicesProbe {
  private def ole2(entry: String): Array[Byte] = {
    val fs = new POIFSFileSystem()
    fs.createDocument(new ByteArrayInputStream(new Array[Byte](4096)), entry)
    val out = new ByteArrayOutputStream()
    fs.writeFilesystem(out)
    fs.close()
    out.toByteArray
  }

  def main(args: Array[String]): Unit = {
    // scalastyle:off println
    for ((name, entry) <- Seq(
        "doc" -> "WordDocument",
        "ppt" -> "PowerPoint Document",
        "xls" -> "Workbook")) {
      println(s"PROBE_$name=" + io.archivesunleashed.matchbox.DetectMimeTypeTika(ole2(entry)))
    }
    // scalastyle:on println
  }
}
