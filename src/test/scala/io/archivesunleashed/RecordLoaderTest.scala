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

import com.google.common.io.Resources
import org.apache.spark.{SparkConf, SparkContext}
import org.junit.runner.RunWith
import org.scalatest.junit.JUnitRunner
import org.scalatest.{BeforeAndAfter, FunSuite}

@RunWith(classOf[JUnitRunner])
class RecordLoaderTest extends FunSuite with BeforeAndAfter {
  private val warcPath = Resources.getResource("warc/example.warc.gz").getPath
  private val master = "local[4]"
  private val appName = "example-spark"
  private var sc: SparkContext = _

  before {
    val conf = new SparkConf()
      .setMaster(master)
      .setAppName(appName)
    conf.set("spark.driver.allowMultipleContexts", "true");
    conf.set(AltSchemeFileSystem.ImplProperty, classOf[AltSchemeFileSystem].getName)
    sc = new SparkContext(conf)
  }

  test("Load WARC") {
    val base = RecordLoader
      .loadArchives(warcPath, sc)
      .keepValidPages()
      .map(x => x.getUrl)
      .take(1)
    assert(base(0) == "http://www.archive.org/")
  }

  // #556: a path on a filesystem other than the default one (as s3a:// is) failed with
  // "Wrong FS: ..., expected: file:///".
  test("Load WARC from a non-default filesystem") {
    val urls = RecordLoader
      .loadArchives(s"${AltSchemeFileSystem.Scheme}://$warcPath", sc)
      .map(_.getUrl)
      .collect()
    val expected = RecordLoader.loadArchives(warcPath, sc).map(_.getUrl).collect()
    assert(urls.nonEmpty)
    assert(urls.toSeq == expected.toSeq)
  }

  test("Load a directory of archives from a non-default filesystem") {
    val dir = new java.io.File(warcPath).getParent
    val count = RecordLoader
      .loadArchives(s"${AltSchemeFileSystem.Scheme}://$dir/*.warc.gz", sc)
      .count()
    assert(count == RecordLoader.loadArchives(s"$dir/*.warc.gz", sc).count())
    assert(count > 0)
  }

  test("s3:// without S3_ENDPOINT gives a clear error") {
    assume(sys.env.get("S3_ENDPOINT").isEmpty)
    val e = intercept[IllegalArgumentException] {
      RecordLoader.loadArchives("s3://bucket/example.warc.gz", sc)
    }
    assert(e.getMessage.contains("S3_ENDPOINT"))
  }

  after {
    if (sc != null) {
      sc.stop()
    }
  }
}
