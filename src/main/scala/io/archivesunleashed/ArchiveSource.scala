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

import java.io.{InputStream, ObjectInputStream, ObjectOutputStream}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.archive.webservices.sparkling.AccessContext
import org.archive.webservices.sparkling.io.{HdfsIO, HybridDfsIO}
import org.archive.webservices.sparkling.util.RddUtil

/**
 * Lists the archive files under a path and opens them, on whichever filesystem the path names.
 *
 * Sparkling's default access context reads every path through Hadoop's default filesystem
 * (`fs.defaultFS`, usually `file:///` or the cluster's HDFS), so a path on any other filesystem,
 * such as `s3a://bucket/...`, failed with "Wrong FS" (#556). Paths are now read as follows:
 *
 *   - `s3://bucket/key` goes through Sparkling's own S3 client (AWS SDK v2), configured by the
 *     `S3_ENDPOINT`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` environment variables on the
 *     driver. Works with S3-compatible stores such as MinIO or Ceph, and with Amazon S3 buckets
 *     in us-east-1 only: the client always signs for that region.
 *   - A path on the default filesystem is read exactly as before.
 *   - Any other Hadoop filesystem path, e.g. `s3a://bucket/key` or `hdfs://other-cluster/...`, is
 *     listed and opened on its own filesystem, using `sc.hadoopConfiguration`, so settings such
 *     as `fs.s3a.access.key` made there also reach the executors.
 */
private[archivesunleashed] object ArchiveSource {
  val S3Scheme = "s3"

  /** Returns the archive files under `path`, and a function that opens one of them raw. */
  def files(path: String, sc: SparkContext): (RDD[String], String => InputStream) = {
    val hadoopPath = new Path(path)
    if (isS3(path)) s3Files(path)
    else {
      val fs = hadoopPath.getFileSystem(sc.hadoopConfiguration)
      if (fs.getUri == HdfsIO.default.fs.getUri) {
        (RddUtil.loadFilesLocality(path), file => HdfsIO.open(file, decompress = false))
      } else {
        implicit val context: AccessContext = AccessContext(HdfsIO(fs))
        // Sparkling prefixes the path with its filesystem's URI, so give it the bare path.
        val bare = fs.makeQualified(hadoopPath).toUri.getPath
        val conf = sc.broadcast(new SerializableConfiguration(sc.hadoopConfiguration))
        (
          RddUtil.loadFilesLocality(bare),
          file => {
            val p = new Path(file)
            p.getFileSystem(conf.value.value).open(p)
          })
      }
    }
  }

  /**
   * Whether `path` (which may be a glob) matches at least one file or directory, checked the same
   * way [[files]] reads it.
   */
  def exists(path: String, conf: Configuration): Boolean = {
    val hadoopPath = new Path(path)
    if (isS3(path)) s3Context(path).dfsIO.files(path).hasNext
    else {
      val matches = hadoopPath.getFileSystem(conf).globStatus(hadoopPath)
      matches != null && matches.nonEmpty
    }
  }

  def isS3(path: String): Boolean = new Path(path).toUri.getScheme == S3Scheme

  private def s3Files(path: String): (RDD[String], String => InputStream) = {
    implicit val context: AccessContext = s3Context(path)
    val dfsIO = context.dfsIO
    (RddUtil.loadFilesLocality(path), file => dfsIO.open(file, decompress = false))
  }

  // Sparkling's S3 client signs every request for us-east-1, and offers no way to change that,
  // so s3:// paths to Amazon S3 buckets in other regions fail; use s3a:// for those.
  private def s3Context(path: String): AccessContext = {
    val context = AccessContext.fromEnv
    if (!context.dfsIO.isInstanceOf[HybridDfsIO]) {
      throw new IllegalArgumentException(
        s"Reading $path needs the ${AccessContext.S3EndpointEnvVar}, " +
          s"${AccessContext.S3AccessKeyEnvVar} and ${AccessContext.S3SecretKeyEnvVar} " +
          "environment variables set on the Spark driver. " +
          "Alternatively, use an s3a:// path with Hadoop's S3A settings.")
    }
    context
  }
}

/** A Hadoop Configuration that can be broadcast to executors. */
private[archivesunleashed] class SerializableConfiguration(@transient var value: Configuration)
    extends Serializable {
  private def writeObject(out: ObjectOutputStream): Unit = {
    out.defaultWriteObject()
    value.write(out)
  }

  private def readObject(in: ObjectInputStream): Unit = {
    value = new Configuration(false)
    value.readFields(in)
  }
}
