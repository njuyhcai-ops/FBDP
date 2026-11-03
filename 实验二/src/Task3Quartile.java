package edu.fin.exp2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Locale;

/*
class Mapper
map(key, line) // line 为一个客户
{
    取出资产
    emit(资产, 1);
}

class Reducer
reduce(已按资产排好序的序列)
{
    位置 = p * (人数 - 1)
    emit(Q25, Q50, Q75);
}
*/
public class Task3Quartile {

  public static class AssetMapper extends Mapper<LongWritable, Text, DoubleWritable, NullWritable> {
    private final DoubleWritable asset = new DoubleWritable();

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] p = Csv.fields(value.toString()); 
      if (Csv.isHeader(p[0])) {
        return;
      }
      asset.set(Csv.num(p[10]));
      context.write(asset, NullWritable.get()); // emit(资产, 1)
    }
  }

  public static class QuartileReducer extends Reducer<DoubleWritable, NullWritable, Text, NullWritable> {
    private double[] data = new double[1024];
    private int size;

    @Override
    protected void reduce(DoubleWritable key, Iterable<NullWritable> values, Context context) {
      double asset = key.get();
      for (NullWritable ignored : values) {
        add(asset);
      }
    }

    private void add(double asset) {
      if (size == data.length) {
        double[] bigger = new double[data.length * 2];
        System.arraycopy(data, 0, bigger, 0, size);
        data = bigger;
      }
      data[size++] = asset;
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
      double q25 = percentile(0.25);
      double q50 = percentile(0.50);
      double q75 = percentile(0.75);
      String line = String.format(Locale.US, "Q25:%s\tQ50:%s\tQ75:%s", fmt(q25), fmt(q50), fmt(q75));
      context.write(new Text(line), NullWritable.get()); // emit(Q25, Q50, Q75)
    }

    //按分位数定义去定义类内函数
    private double percentile(double p) {
      double pos = p * (size - 1);
      int lo = (int) Math.floor(pos);
      int hi = (int) Math.ceil(pos);
      double weight = pos - lo;
      return data[lo] * (1.0 - weight) + data[hi] * weight;
    }

    private static String fmt(double value) {
      return new BigDecimal(Double.toString(value)).setScale(2, RoundingMode.HALF_UP).toPlainString();
    }
  }

  public static boolean run(Configuration base, String input, String output) throws Exception {
    Configuration conf = new Configuration(base);
    JobConf.tune(conf);
    Job job = Job.getInstance(conf, "exp2-task3-quartile");
    job.setJarByClass(Task3Quartile.class);
    job.setMapperClass(AssetMapper.class);
    job.setReducerClass(QuartileReducer.class);
    job.setMapOutputKeyClass(DoubleWritable.class);
    job.setMapOutputValueClass(NullWritable.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(NullWritable.class);
    job.setNumReduceTasks(1);
    FileInputFormat.addInputPath(job, new Path(input));
    Path out = new Path(output);
    JobConf.delete(conf, out);
    FileOutputFormat.setOutputPath(job, out);
    return job.waitForCompletion(true);
  }
}
