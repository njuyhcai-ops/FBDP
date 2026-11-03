package edu.fin.exp2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/*
class Mapper
map(key, line) // line 为一个客户
{
    取出机构、资产、负债、是否逾期
    emit(机构, (1, 资产, 负债, 是否逾期));
}

class Reducer
reduce(机构, 记录列表)
{
    四个数分别相加
    emit(机构, 客户数,总资产,总负债,逾期数);
}
*/
public class Task1OrgStats {

  public static class Agg implements Writable {
    public long count;
    public long assetCents;
    public long debtCents;
    public long bad;

    public void set(long count, long assetCents, long debtCents, long bad) {
      this.count = count;
      this.assetCents = assetCents;
      this.debtCents = debtCents;
      this.bad = bad;
    }

    public void add(Agg other) {
      count += other.count;
      assetCents += other.assetCents;
      debtCents += other.debtCents;
      bad += other.bad;
    }

    @Override
    public void write(DataOutput out) throws IOException {
      out.writeLong(count);
      out.writeLong(assetCents);
      out.writeLong(debtCents);
      out.writeLong(bad);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
      count = in.readLong();
      assetCents = in.readLong();
      debtCents = in.readLong();
      bad = in.readLong();
    }
  }

  public static class OrgMapper extends Mapper<LongWritable, Text, LongWritable, Agg> {
    private final LongWritable org = new LongWritable();
    private final Agg agg = new Agg();

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] p = Csv.fields(value.toString()); // p 为一个客户
      if (Csv.isHeader(p[0])) {
        return;
      }
      long bad = 0;
      if ("1".equals(p[2])) {
        bad = 1;
      }
      org.set(Long.parseLong(p[1]));
      agg.set(1L, Csv.cents(p[10]), Csv.cents(p[11]), bad);
      context.write(org, agg); // emit(机构, (1, 资产, 负债, 是否逾期))
    }
  }

  public static class OrgCombiner extends Reducer<LongWritable, Agg, LongWritable, Agg> {
    private final Agg total = new Agg();

    @Override
    protected void reduce(LongWritable key, Iterable<Agg> values, Context context)
        throws IOException, InterruptedException {
      total.set(0, 0, 0, 0);
      for (Agg value : values) {
        total.add(value);
      }
      context.write(key, total);
    }
  }

  public static class OrgReducer extends Reducer<LongWritable, Agg, LongWritable, Text> {
    private final Agg total = new Agg();
    private final Text out = new Text();

    @Override
    protected void reduce(LongWritable key, Iterable<Agg> values, Context context)
        throws IOException, InterruptedException {
      total.set(0, 0, 0, 0);
      for (Agg value : values) {
        total.add(value);
      }
      out.set(total.count + "," + Csv.money(total.assetCents) + ","
          + Csv.money(total.debtCents) + "," + total.bad);
      context.write(key, out); // emit(机构, 客户数,总资产,总负债,逾期数)
    }
  }

  public static boolean run(Configuration base, String input, String output) throws Exception {
    Configuration conf = new Configuration(base);
    JobConf.tune(conf);
    Job job = Job.getInstance(conf, "exp2-task1-org-stats");
    job.setJarByClass(Task1OrgStats.class);
    job.setMapperClass(OrgMapper.class);
    job.setCombinerClass(OrgCombiner.class);
    job.setReducerClass(OrgReducer.class);
    job.setMapOutputKeyClass(LongWritable.class);
    job.setMapOutputValueClass(Agg.class);
    job.setOutputKeyClass(LongWritable.class);
    job.setOutputValueClass(Text.class);
    job.setNumReduceTasks(1);
    FileInputFormat.addInputPath(job, new Path(input));
    Path out = new Path(output);
    JobConf.delete(conf, out);
    FileOutputFormat.setOutputPath(job, out);
    return job.waitForCompletion(true);
  }
}
