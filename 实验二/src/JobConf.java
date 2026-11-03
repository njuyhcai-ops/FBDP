package edu.fin.exp2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.TaskAttemptContext;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;

public final class JobConf {
  private JobConf() {}

  public static void tune(Configuration conf) {
    conf.setBoolean("mapreduce.job.ubertask.enable", true);
    conf.setLong("mapreduce.job.ubertask.maxbytes", 256L * 1024 * 1024);
    conf.setInt("yarn.app.mapreduce.am.resource.mb", 1536);
    conf.set("yarn.app.mapreduce.am.command-opts", "-Xmx1024m");
    conf.set("mapreduce.output.textoutputformat.separator", "\t");
    conf.setInt("dfs.replication", 2);
  }

  public static void delete(Configuration conf, Path path) throws IOException {
    FileSystem fs = path.getFileSystem(conf);
    if (fs.exists(path)) {
      fs.delete(path, true);
    }
  }

  public static Path partFile(Configuration conf, Path dir) throws IOException {
    FileSystem fs = dir.getFileSystem(conf);
    RemoteIterator<LocatedFileStatus> it = fs.listFiles(dir, false);
    while (it.hasNext()) {
      Path path = it.next().getPath();
      if (path.getName().startsWith("part-")) {
        return path;
      }
    }
    throw new IOException("目录里没有 part 文件: " + dir);
  }

  public static void cache(Job job, Path file, String alias) throws Exception {
    FileSystem fs = file.getFileSystem(job.getConfiguration());
    Path qualified = fs.makeQualified(file);
    job.addCacheFile(new URI(qualified.toUri().toString() + "#" + alias));
  }

  public static BufferedReader openCache(TaskAttemptContext ctx, String alias) throws IOException {
    return reader(new File(alias));
  }

  private static BufferedReader reader(File file) throws IOException {
    return new BufferedReader(new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8));
  }
}
