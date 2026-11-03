package edu.fin.exp2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/*
class Mapper
setup()
{
    读出任务一的机构汇总 → stats
}
map(key, line) // line 为一个客户
{
    取出机构、资产
    if 资产 >= 该机构平均值
        emit(机构, 高于);
    else
        emit(机构, 低于);
}
*/
public class Task2AvgSplit {

  public static class AvgMapper extends Mapper<LongWritable, Text, LongWritable, IntWritable> {
    private final Map<Long, long[]> stats = new HashMap<Long, long[]>();
    private final LongWritable orgOut = new LongWritable();
    private final IntWritable flag = new IntWritable();

    @Override
    protected void setup(Context context) throws IOException {
      // 读出任务一的机构汇总 → stats
      try (BufferedReader reader = JobConf.openCache(context, "orgstats")) {
        String line;
        while ((line = reader.readLine()) != null) {
          String[] cols = line.split("\t");
          String[] numbers = cols[1].split(",");
          long org = Long.parseLong(cols[0]);
          long count = Long.parseLong(numbers[0]);
          long assetCents = Csv.moneyToCents(numbers[1]);
          stats.put(org, new long[] {count, assetCents});
        }
      }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] p = Csv.fields(value.toString()); // p 为一个客户
      if (Csv.isHeader(p[0])) {
        return;
      }
      long orgId = Long.parseLong(p[1]);
      long[] center = stats.get(orgId); // 该机构的客户数和总资产
      long asset = Csv.cents(p[10]);
      orgOut.set(orgId);
      if (asset * center[0] >= center[1]) {
        flag.set(1); // 高于或等于平均值
      } else {
        flag.set(0);
      }
      context.write(orgOut, flag); // emit(机构, 高于或低于)
    }
  }

  public static class AvgReducer extends Reducer<LongWritable, IntWritable, LongWritable, Text> {
    private final Text out = new Text();

    @Override
    protected void reduce(LongWritable key, Iterable<IntWritable> values, Context context)
        throws IOException, InterruptedException {
      long above = 0;
      long below = 0;
      for (IntWritable value : values) {
        if (value.get() == 1) {
          above++;
        } else {
          below++;
        }
      }
      out.set(above + "," + below);
      context.write(key, out);
    }
  }

  public static boolean run(Configuration base, String train, String task1Dir, String output)
      throws Exception {
    Configuration conf = new Configuration(base);
    JobConf.tune(conf);
    Job job = Job.getInstance(conf, "exp2-task2-avg-split");
    job.setJarByClass(Task2AvgSplit.class);
    Path part = JobConf.partFile(conf, new Path(task1Dir));
    JobConf.cache(job, part, "orgstats");
    job.setMapperClass(AvgMapper.class);
    job.setReducerClass(AvgReducer.class);
    job.setMapOutputKeyClass(LongWritable.class);
    job.setMapOutputValueClass(IntWritable.class);
    job.setOutputKeyClass(LongWritable.class);
    job.setOutputValueClass(Text.class);
    job.setNumReduceTasks(1);
    FileInputFormat.addInputPath(job, new Path(train));
    Path out = new Path(output);
    JobConf.delete(conf, out);
    FileOutputFormat.setOutputPath(job, out);
    return job.waitForCompletion(true);
  }
}
