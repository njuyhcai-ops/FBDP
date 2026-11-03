package edu.fin.exp2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;

/*
class Mapper
setup()
{
    读出任务三的四分位数 → q25, q50, q75
}
map(key, line) // line 为一个客户
{
    等级 = 按四分位数划分(资产)
    emit(等级, 七类资产金额);
}

class Reducer
reduce(等级, 金额列表)
{
    占比 = 每一类 / 七类之和
    按占比从大到小 emit(等级, 资产种类, 占比);
}
*/
public class Task4AssetStructure {

  public static class Amounts implements Writable {
    public final double[] value = new double[7];

    @Override
    public void write(DataOutput out) throws IOException {
      for (int i = 0; i < value.length; i++) {
        out.writeDouble(value[i]);
      }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
      for (int i = 0; i < value.length; i++) {
        value[i] = in.readDouble();
      }
    }
  }

  public static class StructureMapper extends Mapper<LongWritable, Text, IntWritable, Amounts> {
    private double q25;
    private double q50;
    private double q75;
    private final IntWritable tier = new IntWritable();
    private final Amounts amounts = new Amounts();

    @Override
    protected void setup(Context context) throws IOException {
      // 读出任务三的四分位数 → q25, q50, q75
      try (BufferedReader reader = JobConf.openCache(context, "quartiles")) {
        double[] q = Csv.parseQuartileLine(reader.readLine());
        q25 = q[0];
        q50 = q[1];
        q75 = q[2];
      }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] p = Csv.fields(value.toString()); // p 为一个客户
      if (Csv.isHeader(p[0])) {
        return;
      }
      for (int i = 0; i < 7; i++) {
        amounts.value[i] = Csv.num(p[3 + i]);
      }
      tier.set(Csv.tier(Csv.num(p[10]), q25, q50, q75));
      context.write(tier, amounts); // emit(等级, 七类资产金额)
    }
  }

  public static class StructureReducer extends Reducer<IntWritable, Amounts, Text, Text> {
    private final double[] sum = new double[7];
    private final Text name = new Text();
    private final Text detail = new Text();

    @Override
    protected void reduce(IntWritable key, Iterable<Amounts> values, Context context)
        throws IOException, InterruptedException {
      Arrays.fill(sum, 0.0);
      for (Amounts amounts : values) {
        for (int i = 0; i < 7; i++) {
          sum[i] += amounts.value[i];
        }
      }
      double total = 0.0;
      for (double amount : sum) {
        total += amount;
      }
      final double[] ratio = new double[7];
      for (int i = 0; i < 7; i++) {
        ratio[i] = sum[i] / total;
      }
      Integer[] order = new Integer[] {0, 1, 2, 3, 4, 5, 6};
      Arrays.sort(order, new Comparator<Integer>() {
        @Override
        public int compare(Integer left, Integer right) {
          return Double.compare(ratio[right], ratio[left]);
        }
      });
      int tierIndex = key.get();
      name.set(Csv.TIER_NAMES[tierIndex]);
      for (int index : order) {
        detail.set(Csv.ASSET_NAMES[index] + "\t" + String.format(Locale.US, "%.4f", ratio[index]));
        context.write(name, detail);
      }
    }
  }

  public static boolean run(Configuration base, String train, String task3Dir, String output)
      throws Exception {
    Configuration conf = new Configuration(base);
    JobConf.tune(conf);
    Job job = Job.getInstance(conf, "exp2-task4-asset-structure");
    job.setJarByClass(Task4AssetStructure.class);
    JobConf.cache(job, JobConf.partFile(conf, new Path(task3Dir)), "quartiles");
    job.setMapperClass(StructureMapper.class);
    job.setReducerClass(StructureReducer.class);
    job.setMapOutputKeyClass(IntWritable.class);
    job.setMapOutputValueClass(Amounts.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);
    job.setNumReduceTasks(1);
    FileInputFormat.addInputPath(job, new Path(train));
    Path out = new Path(output);
    JobConf.delete(conf, out);
    FileOutputFormat.setOutputPath(job, out);
    return job.waitForCompletion(true);
  }
}
