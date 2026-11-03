package edu.fin.exp2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;
import java.util.Locale;

import java.io.BufferedWriter;
import java.io.FileOutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/*
训练集用 train.csv，测试集用 test.csv。训练集上做五折交叉验证，用五折分数选出一种方法，再用这种方法给测试集逐行标注

朴素贝叶斯：分别用统计手段估算先验概率和条件概率，然后比较后验概率。离散特征用拉普拉斯平滑，连续特征用高斯分布，特征的具体估计使用mapreduce来进行分布式计算就行

决策树：先按照最基本方法去遍历走到最深的树，用基尼系数计算Gain即可，剪枝的时候计算剪枝前后的gain，直到不能减为止

KNN:训练只保存样本，不估计参数。预测前用训练集的均值和标准差把特征标准化。K的选取采用五折交叉验证的方法来选取。

主成分分析：训练的时候用主成分分析的方法来对特征进行降维，然后使用降维后的特征用上面三种方法进行训练

最后相当于比较三种朴素方法，以及先主成分分析之后再使用三种方法的分数，选出一种最好的方法
*/
public class Task5 {
  public static final int G = 11;
  private static final double VAR_FLOOR = 1e-9;

  public static class Features {
    public final double[] gaussian = new double[G];
    public int loan;
    public int cred;
    public int tier;
    public int label = -1;
    public String id;
  }

  public static Features parse(String[] fields, boolean train, double q25, double q50, double q75) {
    int moneyAt = train ? 3 : 2;
    int flagAt = train ? 13 : 12;
    Features features = new Features();
    features.id = fields[0];
    double asset = 0.0;
    double debt = 0.0;
    for (int i = 0; i < 10; i++) {
      double amount = Csv.num(fields[moneyAt + i]);
      if (i == 7) {
        asset = amount;
      } else if (i == 8) {
        debt = amount;
      }
      if (amount < 0) {
        amount = 0.0;
      }
      features.gaussian[i] = Math.log1p(amount);
    }
    double leverage = debt / (asset + 1.0);
    features.gaussian[10] = Math.log1p(leverage);
    features.loan = "Y".equals(fields[flagAt]) ? 1 : 0;
    features.cred = "Y".equals(fields[flagAt + 1]) ? 1 : 0;
    features.tier = Csv.tier(asset, q25, q50, q75);
    if (train) {
      features.label = "1".equals(fields[2]) ? 1 : 0;
    }
    return features;
  }

  public static class Stats implements Writable {
    public long count;
    public final double[] sum = new double[G];
    public final double[] sumSq = new double[G];
    public long loan;
    public long cred;
    public final long[] tier = new long[4];

    public void clear() {
      count = 0;
      loan = 0;
      cred = 0;
      Arrays.fill(sum, 0.0);
      Arrays.fill(sumSq, 0.0);
      Arrays.fill(tier, 0L);
    }

    public void addPoint(Features features) {
      count++;
      loan += features.loan;
      cred += features.cred;
      tier[features.tier]++;
      for (int i = 0; i < G; i++) {
        double value = features.gaussian[i];
        sum[i] += value;
        sumSq[i] += value * value;
      }
    }

    public void add(Stats other) {
      count += other.count;
      loan += other.loan;
      cred += other.cred;
      for (int i = 0; i < G; i++) {
        sum[i] += other.sum[i];
        sumSq[i] += other.sumSq[i];
      }
      for (int i = 0; i < 4; i++) {
        tier[i] += other.tier[i];
      }
    }

    @Override
    public void write(DataOutput out) throws IOException {
      out.writeLong(count);
      for (int i = 0; i < G; i++) {
        out.writeDouble(sum[i]);
      }
      for (int i = 0; i < G; i++) {
        out.writeDouble(sumSq[i]);
      }
      out.writeLong(loan);
      out.writeLong(cred);
      for (int i = 0; i < 4; i++) {
        out.writeLong(tier[i]);
      }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
      count = in.readLong();
      for (int i = 0; i < G; i++) {
        sum[i] = in.readDouble();
      }
      for (int i = 0; i < G; i++) {
        sumSq[i] = in.readDouble();
      }
      loan = in.readLong();
      cred = in.readLong();
      for (int i = 0; i < 4; i++) {
        tier[i] = in.readLong();
      }
    }
  }

  public static class GaussModel {
    static class Cls {
      long count;
      double prior;
      double[] mean;
      double[] var;
      double pLoan;
      double pCred;
      final double[] pTier = new double[4];
    }

    final Cls[] classes = new Cls[2];

    static GaussModel load(BufferedReader reader) throws IOException {
      GaussModel model = new GaussModel();
      String line;
      while ((line = reader.readLine()) != null) {
        String[] parts = line.split("\\t");
        int label = Integer.parseInt(parts[0]);
        Cls cls = new Cls();
        cls.count = Long.parseLong(parts[1]);
        cls.mean = parseDoubles(parts[2], G);
        cls.var = parseDoubles(parts[3], G);
        long loan = Long.parseLong(parts[4]);
        long cred = Long.parseLong(parts[5]);
        long[] tiers = parseLongs(parts[6], 4);
        cls.pLoan = (loan + 1.0) / (cls.count + 2.0);
        cls.pCred = (cred + 1.0) / (cls.count + 2.0);
        for (int i = 0; i < 4; i++) {
          cls.pTier[i] = (tiers[i] + 1.0) / (cls.count + 4.0);
        }
        model.classes[label] = cls;
      }
      double total = model.classes[0].count + model.classes[1].count;
      model.classes[0].prior = model.classes[0].count / total;
      model.classes[1].prior = model.classes[1].count / total;
      return model;
    }

    int predict(Features features) {
      return score(classes[1], features) > score(classes[0], features) ? 1 : 0;
    }

    private static double score(Cls cls, Features features) {
      double value = Math.log(cls.prior);
      for (int i = 0; i < G; i++) {
        double diff = features.gaussian[i] - cls.mean[i];
        double var = cls.var[i];
        value += -0.5 * (Math.log(2.0 * Math.PI * var) + diff * diff / var);
      }
      value += Math.log(features.loan == 1 ? cls.pLoan : 1.0 - cls.pLoan);
      value += Math.log(features.cred == 1 ? cls.pCred : 1.0 - cls.pCred);
      value += Math.log(cls.pTier[features.tier]);
      return value;
    }
  }

  public static class TrainMapper extends Mapper<LongWritable, Text, IntWritable, Stats> {
    private double q25;
    private double q50;
    private double q75;
    private final IntWritable label = new IntWritable();
    private final Stats stats = new Stats();

    @Override
    protected void setup(Context context) throws IOException {
      // 读出任务三的四分位数
      double[] q = readQuartiles(context);
      q25 = q[0];
      q50 = q[1];
      q75 = q[2];
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] p = Csv.fields(value.toString()); // p 为一个客户
      if (Csv.isHeader(p[0])) {
        return;
      }
      Features features = parse(p, true, q25, q50, q75);
      stats.clear();
      stats.addPoint(features);
      label.set(features.label);
      context.write(label, stats); // emit(标签, 特征)
    }
  }

  public static class MergeCombiner extends Reducer<IntWritable, Stats, IntWritable, Stats> {
    private final Stats total = new Stats();

    @Override
    protected void reduce(IntWritable key, Iterable<Stats> values, Context context)
        throws IOException, InterruptedException {
      total.clear();
      for (Stats value : values) {
        total.add(value);
      }
      context.write(key, total);
    }
  }

  public static class ModelReducer extends Reducer<IntWritable, Stats, Text, NullWritable> {
    private final Stats total = new Stats();

    @Override
    protected void reduce(IntWritable key, Iterable<Stats> values, Context context)
        throws IOException, InterruptedException {
      total.clear();
      for (Stats value : values) {
        total.add(value);
      }
      double[] mean = new double[G];
      double[] var = new double[G];
      for (int i = 0; i < G; i++) {
        mean[i] = total.sum[i] / total.count;
        double variance = (total.sumSq[i] - total.sum[i] * total.sum[i] / total.count) / (total.count - 1);
        if (!(variance >= VAR_FLOOR)) {
          variance = VAR_FLOOR;
        }
        var[i] = variance;
      }
      String line = key.get() + "\t" + total.count + "\t" + join(mean) + "\t" + join(var)
          + "\t" + total.loan + "\t" + total.cred + "\t"
          + total.tier[0] + "," + total.tier[1] + "," + total.tier[2] + "," + total.tier[3];
      context.write(new Text(line), NullWritable.get());
    }
  }

  public static class PredictMapper extends Mapper<LongWritable, Text, Text, Text> {
    private double q25;
    private double q50;
    private double q75;
    private GaussModel model;
    private final Text id = new Text();
    private final Text pred = new Text();

    @Override
    protected void setup(Context context) throws IOException {
      // 读出四分位数和模型 → model
      double[] q = readQuartiles(context);
      q25 = q[0];
      q50 = q[1];
      q75 = q[2];
      BufferedReader reader = JobConf.openCache(context, "model");
      model = GaussModel.load(reader);
      reader.close();
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] p = Csv.fields(value.toString()); // p 为一个客户
      if (Csv.isHeader(p[0])) {
        return;
      }
      Features features = parse(p, false, q25, q50, q75);
      int index = 0;
      if (features.loan == 1) {
        index = model.predict(features);
      }
      id.set(features.id);
      pred.set(Integer.toString(index));
      context.write(id, pred); // emit(客户号, 0或1)
    }
  }

  public static class IdentityReducer extends Reducer<Text, Text, Text, Text> {
    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {
      for (Text value : values) {
        context.write(key, value);
      }
    }
  }

  public static class EvalMapper extends Mapper<LongWritable, Text, Text, Text> {
    private double q25;
    private double q50;
    private double q75;
    private GaussModel model;
    private final Text metric = new Text();

    @Override
    protected void setup(Context context) throws IOException {
      double[] q = readQuartiles(context);
      q25 = q[0];
      q50 = q[1];
      q75 = q[2];
      try (BufferedReader reader = JobConf.openCache(context, "model")) {
        model = GaussModel.load(reader);
      }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      String[] fields = Csv.fields(value.toString());
      if (Csv.isHeader(fields[0])) {
        return;
      }
      Features features = parse(fields, true, q25, q50, q75);
      int predicted = features.loan == 0 ? 0 : model.predict(features);
      String name;
      if (predicted == 1 && features.label == 1) {
        name = "TP";
      } else if (predicted == 1) {
        name = "FP";
      } else if (features.label == 0) {
        name = "TN";
      } else {
        name = "FN";
      }
      metric.set(name);
      context.write(new Text("ALL"), metric);
    }
  }

  public static class EvalReducer extends Reducer<Text, Text, Text, Text> {
    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {
      long tp = 0;
      long fp = 0;
      long tn = 0;
      long fn = 0;
      for (Text value : values) {
        String name = value.toString();
        if ("TP".equals(name)) {
          tp++;
        } else if ("FP".equals(name)) {
          fp++;
        } else if ("TN".equals(name)) {
          tn++;
        } else if ("FN".equals(name)) {
          fn++;
        }
      }
      long total = tp + fp + tn + fn;
      double accuracy = (tp + tn) * 1.0 / total;
      double precision = (tp + fp) == 0 ? 0.0 : tp * 1.0 / (tp + fp);
      double recall = (tp + fn) == 0 ? 0.0 : tp * 1.0 / (tp + fn);
      String summary = String.format(Locale.US,
          "TP=%d\tFP=%d\tTN=%d\tFN=%d\tACCURACY=%.4f\tPRECISION=%.4f\tRECALL=%.4f",
          tp, fp, tn, fn, accuracy, precision, recall);
      context.write(new Text("metrics"), new Text(summary));
    }
  }

  public static boolean train(Configuration base, String train, String task3Dir, String output)
      throws Exception {
    Configuration conf = new Configuration(base);
    JobConf.tune(conf);
    Job job = Job.getInstance(conf, "exp2-task5-train");
    job.setJarByClass(Task5.class);
    JobConf.cache(job, JobConf.partFile(conf, new Path(task3Dir)), "quartiles");
    job.setMapperClass(TrainMapper.class);
    job.setCombinerClass(MergeCombiner.class);
    job.setReducerClass(ModelReducer.class);
    job.setMapOutputKeyClass(IntWritable.class);
    job.setMapOutputValueClass(Stats.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(NullWritable.class);
    job.setNumReduceTasks(1);
    FileInputFormat.addInputPath(job, new Path(train));
    Path out = new Path(output);
    JobConf.delete(conf, out);
    FileOutputFormat.setOutputPath(job, out);
    return job.waitForCompletion(true);
  }

  public static boolean predict(Configuration base, String test, String task3Dir, String modelDir,
      String output) throws Exception {
    return scoreJob(base, test, task3Dir, modelDir, output, "exp2-task5-predict",
        PredictMapper.class, IdentityReducer.class, Text.class, Text.class);
  }

  public static boolean evaluate(Configuration base, String train, String task3Dir, String modelDir,
      String output) throws Exception {
    return scoreJob(base, train, task3Dir, modelDir, output, "exp2-task5-eval",
        EvalMapper.class, EvalReducer.class, Text.class, Text.class);
  }

  private static boolean scoreJob(Configuration base, String input, String task3Dir, String modelDir,
      String output, String name, Class<? extends Mapper> mapper, Class<? extends Reducer> reducer,
      Class<?> outKey, Class<?> outValue) throws Exception {
    Configuration conf = new Configuration(base);
    JobConf.tune(conf);
    Job job = Job.getInstance(conf, name);
    job.setJarByClass(Task5.class);
    JobConf.cache(job, JobConf.partFile(conf, new Path(task3Dir)), "quartiles");
    JobConf.cache(job, JobConf.partFile(conf, new Path(modelDir)), "model");
    job.setMapperClass(mapper);
    job.setReducerClass(reducer);
    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(Text.class);
    job.setOutputKeyClass(outKey);
    job.setOutputValueClass(outValue);
    job.setNumReduceTasks(1);
    FileInputFormat.addInputPath(job, new Path(input));
    Path out = new Path(output);
    JobConf.delete(conf, out);
    FileOutputFormat.setOutputPath(job, out);
    return job.waitForCompletion(true);
  }

  private static double[] readQuartiles(TaskAttemptContext context) throws IOException {
    try (BufferedReader reader = JobConf.openCache(context, "quartiles")) {
      return Csv.parseQuartileLine(reader.readLine());
    }
  }

  private static String join(double[] values) {
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < values.length; i++) {
      if (i > 0) {
        builder.append(',');
      }
      builder.append(Double.toString(values[i]));
    }
    return builder.toString();
  }

  private static double[] parseDoubles(String text, int expected) {
    String[] parts = text.split(",");
    double[] values = new double[expected];
    for (int i = 0; i < expected; i++) {
      values[i] = Double.parseDouble(parts[i]);
    }
    return values;
  }

  private static long[] parseLongs(String text, int expected) {
    String[] parts = text.split(",");
    long[] values = new long[expected];
    for (int i = 0; i < expected; i++) {
      values[i] = Long.parseLong(parts[i]);
    }
    return values;
  }

  public static boolean run(Configuration base, String train, String test, String output, String summary)
      throws Exception {
    Configuration conf = new Configuration(base);
    JobConf.tune(conf);
    conf.setLong("mapreduce.input.fileinputformat.split.maxsize", Long.MAX_VALUE);
    conf.setInt("mapreduce.task.timeout", 21600000);
    conf.set("task5.summary", summary);
    Job job = Job.getInstance(conf, "exp2-task5");
    job.setJarByClass(Task5.class);
    JobConf.cache(job, new Path(test), "officialtest");
    job.setMapperClass(ExtraMapper.class);
    job.setReducerClass(IdentityReducer.class);
    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(Text.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);
    job.setNumReduceTasks(1);
    FileInputFormat.addInputPath(job, new Path(train));
    Path out = new Path(output);
    JobConf.delete(conf, out);
    JobConf.delete(conf, new Path(summary));
    FileOutputFormat.setOutputPath(job, out);
    return job.waitForCompletion(true);
  }

  public static class ExtraMapper extends Mapper<LongWritable, Text, Text, Text> {
    private final java.util.List<String> lines = new java.util.ArrayList<String>();

    @Override
    protected void map(LongWritable key, Text value, Context context) {
      String line = value.toString().replace("\r", "");
      if (!line.isEmpty()) {
        lines.add(line);
      }
    }

    @Override
    protected void cleanup(Context context) throws java.io.IOException, InterruptedException {
      java.util.List<String> testLines = new java.util.ArrayList<String>();
      try (BufferedReader reader = JobConf.openCache(context, "officialtest")) {
        String raw;
        while ((raw = reader.readLine()) != null) {
          raw = raw.replace("\r", "");
          if (!raw.isEmpty()) {
            testLines.add(raw);
          }
        }
      }
      Task5Compare.tick = new Runnable() {
        public void run() {
          context.progress();
        }
      };
      Task5Compare.Result result;
      try {
        result = Task5Compare.compute(lines, testLines);
      } catch (Exception e) {
        throw new java.io.IOException(e);
      }
      Path summary = new Path(context.getConfiguration().get("task5.summary"));
      FileSystem fs = summary.getFileSystem(context.getConfiguration());
      fs.mkdirs(summary);
      try (FSDataOutputStream out = fs.create(new Path(summary, "results.txt"), true)) {
        for (String line : result.lines) {
          out.write(line.getBytes(StandardCharsets.UTF_8));
          out.write('\n');
        }
      }
      Text id = new Text();
      Text label = new Text();
      for (int i = 0; i < result.ids.length; i++) {
        id.set(result.ids[i]);
        label.set(Integer.toString(result.pred[i]));
        context.write(id, label);
      }
    }
  }

}



/** 与 CPython 3 的 random.Random 使用同一个 Mersenne Twister，划分样本时顺序一致。 */
final class PyRandom {
  private static final int N = 624;
  private static final int M = 397;
  private static final int MATRIX_A = 0x9908b0df;
  private static final int UPPER = 0x80000000;
  private static final int LOWER = 0x7fffffff;

  private final int[] mt = new int[N];
  private int index = N;

  PyRandom(long seed) {
    int[] key = new int[] {(int) seed};
    initGenRand(19650218);
    int i = 1;
    int j = 0;
    for (int k = N; k > 0; k--) {
      int prev = mt[i - 1];
      long mixed = Integer.toUnsignedLong(prev ^ (prev >>> 30)) * 1664525L;
      mt[i] = (int) ((Integer.toUnsignedLong(mt[i]) ^ mixed) + Integer.toUnsignedLong(key[j]) + j);
      i++;
      j++;
      if (i >= N) {
        mt[0] = mt[N - 1];
        i = 1;
      }
      if (j >= key.length) {
        j = 0;
      }
    }
    for (int k = N - 1; k > 0; k--) {
      int prev = mt[i - 1];
      long mixed = Integer.toUnsignedLong(prev ^ (prev >>> 30)) * 1566083941L;
      mt[i] = (int) ((Integer.toUnsignedLong(mt[i]) ^ mixed) - i);
      i++;
      if (i >= N) {
        mt[0] = mt[N - 1];
        i = 1;
      }
    }
    mt[0] = UPPER;
    index = N;
  }

  private void initGenRand(int seed) {
    mt[0] = seed;
    for (int i = 1; i < N; i++) {
      int prev = mt[i - 1];
      long mixed = Integer.toUnsignedLong(prev ^ (prev >>> 30));
      mt[i] = (int) (1812433253L * mixed + i);
    }
    index = N;
  }

  private int nextInt32() {
    if (index >= N) {
      for (int kk = 0; kk < N - M; kk++) {
        int y = (mt[kk] & UPPER) | (mt[kk + 1] & LOWER);
        mt[kk] = mt[kk + M] ^ (y >>> 1) ^ ((y & 1) == 0 ? 0 : MATRIX_A);
      }
      for (int kk = N - M; kk < N - 1; kk++) {
        int y = (mt[kk] & UPPER) | (mt[kk + 1] & LOWER);
        mt[kk] = mt[kk + (M - N)] ^ (y >>> 1) ^ ((y & 1) == 0 ? 0 : MATRIX_A);
      }
      int y = (mt[N - 1] & UPPER) | (mt[0] & LOWER);
      mt[N - 1] = mt[M - 1] ^ (y >>> 1) ^ ((y & 1) == 0 ? 0 : MATRIX_A);
      index = 0;
    }
    int y = mt[index++];
    y ^= (y >>> 11);
    y ^= (y << 7) & 0x9d2c5680;
    y ^= (y << 15) & 0xefc60000;
    y ^= (y >>> 18);
    return y;
  }

  private int getRandBits(int bits) {
    return nextInt32() >>> (32 - bits);
  }

  int randBelow(int bound) {
    int bits = 32 - Integer.numberOfLeadingZeros(bound);
    int value = getRandBits(bits);
    while (value >= bound) {
      value = getRandBits(bits);
    }
    return value;
  }

  void shuffle(List<?> items) {
    for (int i = items.size() - 1; i > 0; i--) {
      int j = randBelow(i + 1);
      swap(items, i, j);
    }
  }

  int[] sampleIndexes(int population, int count) {
    int[] result = new int[count];
    int setSize = 21;
    if (count > 5) {
      setSize += (int) Math.pow(4, Math.ceil(Math.log(count * 3.0) / Math.log(4.0)));
    }
    if (population <= setSize) {
      int[] pool = new int[population];
      for (int i = 0; i < population; i++) {
        pool[i] = i;
      }
      for (int i = 0; i < count; i++) {
        int j = randBelow(population - i);
        result[i] = pool[j];
        pool[j] = pool[population - i - 1];
      }
      return result;
    }
    boolean[] selected = new boolean[population];
    for (int i = 0; i < count; i++) {
      int j = randBelow(population);
      while (selected[j]) {
        j = randBelow(population);
      }
      selected[j] = true;
      result[i] = j;
    }
    return result;
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static void swap(List items, int i, int j) {
    Object tmp = items.get(i);
    items.set(i, items.get(j));
    items.set(j, tmp);
  }
}



/**
 * 朴素贝叶斯、K 近邻、决策树、线性概率和 Logit。
 * 五折只用 train.csv。选出方法和 K 之后，用全部训练行拟合，再预测 test.csv。
 */
final class Task5Compare {
  private static final int SEED = 42;
  private static final int FOLDS = 5;
  static Runnable tick = new Runnable() {
    public void run() {
    }
  };
  private static final int[] KS = {1, 3, 5, 7, 11, 15, 21, 31};
  private static final int[] DEPTHS = {1, 2, 3, 4, 5, 6, 8};
  private static final int FULL_DEPTH = 8;
  private static final int MIN_LEAF = 20;
  private static final double VAR_FLOOR = 1e-9;
  private static final double[] LEARN_FRACTIONS = {0.2, 0.4, 0.6, 0.8, 1.0};

  static final class Result {
    List<String> lines;
    String[] ids;
    int[] pred;
  }

  private static final class Row {
    final String id;
    final double[] x;
    final int y;

    Row(String id, double[] x, int y) {
      this.id = id;
      this.x = x;
      this.y = y;
    }
  }

  private static final class Node {
    int feat = -1;
    double thr;
    Node left;
    Node right;
    int pred;
    int n0;
    int n1;

    Node(int pred, int n0, int n1) {
      this.pred = pred;
      this.n0 = n0;
      this.n1 = n1;
    }
  }

  private static final class Score {
    long tp;
    long fp;
    long tn;
    long fn;
    double accuracy;
    double precision;
    double recall;
    double f1;
  }

  static Result compute(List<String> trainLines, List<String> testLines) throws Exception {
    List<Row> trainRows = loadRows(trainLines, true);
    List<Row> testRows = loadRows(testLines, false);
    int positives = 0;
    for (Row row : trainRows) {
      positives += row.y;
    }
    System.out.println("训练集 " + trainRows.size() + "，逾期 " + positives
        + "，测试集 " + testRows.size());

    List<List<Row>[]> splits = foldsOf(trainRows, FOLDS, new PyRandom(SEED));
    List<Score> nbFold = new ArrayList<Score>();
    List<List<Score>> depthFold = new ArrayList<List<Score>>();
    for (int depth : DEPTHS) {
      depthFold.add(new ArrayList<Score>());
    }
    List<List<Score>> knnFold = new ArrayList<List<Score>>();
    for (int k : KS) {
      knnFold.add(new ArrayList<Score>());
    }
    List<Score> pruneBefore = new ArrayList<Score>();
    List<Score> pruneAfter = new ArrayList<Score>();
    List<List<double[]>> prunePaths = new ArrayList<List<double[]>>();

    List<Score> pcaNbFold = new ArrayList<Score>();
    List<List<Score>> pcaKnnFold = new ArrayList<List<Score>>();
    for (int k = 0; k < KS.length; k++) {
      pcaKnnFold.add(new ArrayList<Score>());
    }
    List<Score> pcaTreeFold = new ArrayList<Score>();
    List<Score> lpmFold = new ArrayList<Score>();
    List<Score> logitFold = new ArrayList<Score>();
    int deep = 40;

    for (int fold = 0; fold < splits.size(); fold++) {
      System.out.println("第 " + (fold + 1) + " 折");
      List<Row> tr = splits.get(fold)[0];
      List<Row> va = splits.get(fold)[1];
      double[][] xsTr = xs(tr);
      int[] ysTr = ys(tr);
      double[][] xsVa = xs(va);
      int[] ysVa = ys(va);
      nbFold.add(metrics(ysVa, predictNb(fitNb(xsTr, ysTr, false), xsVa)));
      double[] regMean = new double[xsTr[0].length];
      double[] regScale = new double[xsTr[0].length];
      standardizeFit(xsTr, regMean, regScale);
      double[][] regTr = applyStandard(xsTr, regMean, regScale);
      double[][] regVa = applyStandard(xsVa, regMean, regScale);
      double[] ysd = asDouble(ysTr);
      lpmFold.add(metrics(ysVa, predictLinear(fitLpm(regTr, ysd), regVa, 0.5)));
      logitFold.add(metrics(ysVa, predictLinear(fitLogit(regTr, ysd), regVa, 0.0)));

      Node full = buildTree(xsTr, ysTr, range(ysTr.length), 0, deep, MIN_LEAF);
      Score before = metrics(ysVa, predictTreeAll(full, xsVa));
      pruneBefore.add(before);
      Node pruned = pruneUntilStop(full, xsVa, ysVa);
      Score after = metrics(ysVa, predictTreeAll(pruned, xsVa));
      pruneAfter.add(after);
      depthFold.get(0).add(after);

      PcaModel pcaFold = fitPca(xsTr);
      double[][] zTr = project(pcaFold, xsTr);
      double[][] zVa = project(pcaFold, xsVa);
      pcaNbFold.add(metrics(ysVa, predictNb(fitNb(zTr, ysTr, true), zVa)));
      Node pcaFull = buildTree(zTr, ysTr, range(ysTr.length), 0, deep, MIN_LEAF);
      pruneUntilStop(pcaFull, zVa, ysVa);
      pcaTreeFold.add(metrics(ysVa, predictTreeAll(pcaFull, zVa)));

      double[] means = new double[xsTr[0].length];
      double[] scales = new double[xsTr[0].length];
      standardizeFit(xsTr, means, scales);
      long t1 = System.currentTimeMillis();
      int[][] knnPreds = knnPredict(applyStandard(xsTr, means, scales), ysTr,
          applyStandard(xsVa, means, scales), KS);
      for (int k = 0; k < KS.length; k++) {
        knnFold.get(k).add(metrics(ysVa, knnPreds[k]));
      }
      double[] zMeans = new double[zTr[0].length];
      double[] zScales = new double[zTr[0].length];
      standardizeFit(zTr, zMeans, zScales);
      int[][] pcaKnn = knnPredict(applyStandard(zTr, zMeans, zScales), ysTr,
          applyStandard(zVa, zMeans, zScales), KS);
      for (int k = 0; k < KS.length; k++) {
        pcaKnnFold.get(k).add(metrics(ysVa, pcaKnn[k]));
      }
      System.out.println(String.format(Locale.US,
          "  贝叶斯 F1 %.4f  剪枝前 %.4f  剪枝后 %.4f  主成分 %d  KNN %.1fs",
          nbFold.get(nbFold.size() - 1).f1, before.f1, after.f1, pcaFold.k,
          (System.currentTimeMillis() - t1) / 1000.0));
    }

    Score nbCv = meanMetrics(nbFold);
    Score treeCv = meanMetrics(depthFold.get(0));
    Score pcaNbCv = meanMetrics(pcaNbFold);
    Score pcaTreeCv = meanMetrics(pcaTreeFold);
    Score lpmCv = meanMetrics(lpmFold);
    Score logitCv = meanMetrics(logitFold);
    Score[] knnCv = new Score[KS.length];
    Score[] pcaKnnCv = new Score[KS.length];
    int bestKAt = 0;
    int bestPcaKAt = 0;
    for (int k = 0; k < KS.length; k++) {
      knnCv[k] = meanMetrics(knnFold.get(k));
      pcaKnnCv[k] = meanMetrics(pcaKnnFold.get(k));
      if (knnCv[k].f1 > knnCv[bestKAt].f1) {
        bestKAt = k;
      }
      if (pcaKnnCv[k].f1 > pcaKnnCv[bestPcaKAt].f1) {
        bestPcaKAt = k;
      }
    }
    int bestK = KS[bestKAt];
    int bestPcaK = KS[bestPcaKAt];
    String[] names = {"朴素贝叶斯", "K近邻", "决策树", "PCA+朴素贝叶斯", "PCA+K近邻", "PCA+决策树", "线性概率", "Logit"};
    Score[] cvScores = {nbCv, knnCv[bestKAt], treeCv, pcaNbCv, pcaKnnCv[bestPcaKAt], pcaTreeCv, lpmCv, logitCv};
    int winnerAt = 0;
    for (int i = 1; i < cvScores.length; i++) {
      if (cvScores[i].f1 > cvScores[winnerAt].f1) {
        winnerAt = i;
      }
    }

    System.out.println("用全部训练集拟合，预测 test.csv");
    double[][] xsTrain = xs(trainRows);
    int[] ysTrain = ys(trainRows);
    double[][] xsTest = xs(testRows);
    int[] nbPred = predictNb(fitNb(xsTrain, ysTrain, false), xsTest);
    double[] means = new double[xsTrain[0].length];
    double[] scales = new double[xsTrain[0].length];
    standardizeFit(xsTrain, means, scales);
    int[] knnPred = knnPredict(applyStandard(xsTrain, means, scales), ysTrain,
        applyStandard(xsTest, means, scales), new int[] {bestK})[0];
    List<Row> pruneFit = new ArrayList<Row>();
    List<Row> pruneVal = new ArrayList<Row>();
    stratifiedSplit(trainRows, 0.25, new PyRandom(SEED + 2), pruneFit, pruneVal);
    double[][] xsPf = xs(pruneFit);
    int[] ysPf = ys(pruneFit);
    double[][] xsPv = xs(pruneVal);
    int[] ysPv = ys(pruneVal);
    Node grown = buildTree(xsPf, ysPf, range(ysPf.length), 0, 40, MIN_LEAF);
    int leavesBefore = leafCount(grown);
    pruneUntilStop(grown, xsPv, ysPv);
    int[] treePred = predictTreeAll(grown, xsTest);
    int leavesAfter = leafCount(grown);

    PcaModel pca = fitPca(xsTrain);
    double[][] zTrain = project(pca, xsTrain);
    double[][] zTest = project(pca, xsTest);
    int[] pcaNbPred = predictNb(fitNb(zTrain, ysTrain, true), zTest);
    double[] zMeans = new double[zTrain[0].length];
    double[] zScales = new double[zTrain[0].length];
    standardizeFit(zTrain, zMeans, zScales);
    int[] pcaKnnPred = knnPredict(applyStandard(zTrain, zMeans, zScales), ysTrain,
        applyStandard(zTest, zMeans, zScales), new int[] {bestPcaK})[0];
    double[][] zPf = project(pca, xsPf);
    double[][] zPv = project(pca, xsPv);
    Node pcaGrown = buildTree(zPf, ysPf, range(ysPf.length), 0, 40, MIN_LEAF);
    pruneUntilStop(pcaGrown, zPv, ysPv);
    int[] pcaTreePred = predictTreeAll(pcaGrown, zTest);
    double[] regMean = new double[xsTrain[0].length];
    double[] regScale = new double[xsTrain[0].length];
    standardizeFit(xsTrain, regMean, regScale);
    double[][] regTrain = applyStandard(xsTrain, regMean, regScale);
    double[][] regTest = applyStandard(xsTest, regMean, regScale);
    double[] ysd = asDouble(ysTrain);
    int[] lpmPred = predictLinear(fitLpm(regTrain, ysd), regTest, 0.5);
    int[] logitPred = predictLinear(fitLogit(regTrain, ysd), regTest, 0.0);
    int[][] preds = {nbPred, knnPred, treePred, pcaNbPred, pcaKnnPred, pcaTreePred, lpmPred, logitPred};

    List<String> lines = new ArrayList<String>();
    lines.add("训练集 " + trainRows.size() + " 条，其中逾期 " + positives + " 条。五折交叉验证。");
    lines.add("测试集 " + testRows.size() + " 条，来自 test.csv，没有标签。");
    lines.add("K 近邻按五折 F1 选出 k=" + bestK + "。主成分后再选 k=" + bestPcaK + "。");
    lines.add(String.format(Locale.US, "训练集上主成分保留 %d 个，累计方差 %.4f。", pca.k, pca.kept));
    lines.add("五折 F1 最高的是" + names[winnerAt] + "。");
    lines.add(String.format(Locale.US, "剪枝前平均 F1 %.4f，剪到验证集不再提高后平均 F1 %.4f。",
        averageF1(pruneBefore), averageF1(pruneAfter)));
    lines.add("");
    lines.add("五折平均：");
    for (int i = 0; i < names.length; i++) {
      lines.add(names[i] + "  " + fmt(cvScores[i]));
    }
    lines.add("");
    lines.add("官方测试集预测人数：");
    for (int i = 0; i < names.length; i++) {
      int overdue = countOnes(preds[i]);
      lines.add(names[i] + "  预测逾期 " + overdue + "  预测正常 " + (preds[i].length - overdue));
    }
    lines.add("决策树剪枝用训练集内部的四分之一，剪枝前 " + leavesBefore + " 叶，剪枝后 " + leavesAfter + " 叶。");
    lines.add("测试集逐行标注使用" + names[winnerAt] + "，写入 task5/part-r-00000。");
    lines.add("K曲线");
    for (int k = 0; k < KS.length; k++) {
      lines.add(String.format(Locale.US, "K\t%d\t%.4f\t%.4f", KS[k], knnCv[k].f1, knnCv[k].recall));
    }
    Result result = new Result();
    result.lines = lines;
    result.pred = preds[winnerAt];
    result.ids = new String[testRows.size()];
    for (int i = 0; i < testRows.size(); i++) {
      result.ids[i] = testRows.get(i).id;
    }
    return result;
  }

  private static int countOnes(int[] pred) {
    int count = 0;
    for (int value : pred) {
      if (value == 1) {
        count++;
      }
    }
    return count;
  }

  private static List<Row> stratifiedSample(List<Row> rows, int n, PyRandom rng) {
    List<Row> pos = new ArrayList<Row>();
    List<Row> neg = new ArrayList<Row>();
    for (Row row : rows) {
      if (row.y == 1) {
        pos.add(row);
      } else {
        neg.add(row);
      }
    }
    rng.shuffle(pos);
    rng.shuffle(neg);
    int nPos = pyRound(n * (pos.size() * 1.0 / rows.size()));
    nPos = Math.max(1, Math.min(pos.size(), nPos));
    int nNeg = Math.min(neg.size(), n - nPos);
    List<Row> sample = new ArrayList<Row>();
    sample.addAll(pos.subList(0, nPos));
    sample.addAll(neg.subList(0, nNeg));
    rng.shuffle(sample);
    return sample;
  }

  private static void stratifiedSplit(List<Row> rows, double testRatio, PyRandom rng,
      List<Row> train, List<Row> test) {
    List<Row> pos = new ArrayList<Row>();
    List<Row> neg = new ArrayList<Row>();
    for (Row row : rows) {
      if (row.y == 1) {
        pos.add(row);
      } else {
        neg.add(row);
      }
    }
    rng.shuffle(pos);
    rng.shuffle(neg);
    cut(pos, testRatio, train, test);
    cut(neg, testRatio, train, test);
    rng.shuffle(train);
    rng.shuffle(test);
  }

  private static void cut(List<Row> group, double testRatio, List<Row> train, List<Row> test) {
    int nTest = pyRound(group.size() * testRatio);
    train.addAll(group.subList(nTest, group.size()));
    test.addAll(group.subList(0, nTest));
  }

  private static List<List<Row>[]> foldsOf(List<Row> rows, int k, PyRandom rng) {
    List<Row> pos = new ArrayList<Row>();
    List<Row> neg = new ArrayList<Row>();
    for (Row row : rows) {
      if (row.y == 1) {
        pos.add(row);
      } else {
        neg.add(row);
      }
    }
    rng.shuffle(pos);
    rng.shuffle(neg);
    List<List<Row>> buckets = new ArrayList<List<Row>>();
    for (int i = 0; i < k; i++) {
      buckets.add(new ArrayList<Row>());
    }
    for (int i = 0; i < pos.size(); i++) {
      buckets.get(i % k).add(pos.get(i));
    }
    for (int i = 0; i < neg.size(); i++) {
      buckets.get(i % k).add(neg.get(i));
    }
    List<List<Row>[]> splits = new ArrayList<List<Row>[]>();
    for (int i = 0; i < k; i++) {
      List<Row> val = new ArrayList<Row>(buckets.get(i));
      List<Row> train = new ArrayList<Row>();
      for (int j = 0; j < k; j++) {
        if (j != i) {
          train.addAll(buckets.get(j));
        }
      }
      rng.shuffle(train);
      rng.shuffle(val);
      @SuppressWarnings("unchecked")
      List<Row>[] pair = new List[] {train, val};
      splits.add(pair);
    }
    return splits;
  }

  private static List<Row> takeFraction(List<Row> rows, double fraction, PyRandom rng) {
    List<Row> pos = new ArrayList<Row>();
    List<Row> neg = new ArrayList<Row>();
    for (Row row : rows) {
      if (row.y == 1) {
        pos.add(row);
      } else {
        neg.add(row);
      }
    }
    rng.shuffle(pos);
    rng.shuffle(neg);
    int nPos = Math.max(1, pyRound(pos.size() * fraction));
    int nNeg = Math.max(1, pyRound(neg.size() * fraction));
    List<Row> chosen = new ArrayList<Row>();
    chosen.addAll(pos.subList(0, nPos));
    chosen.addAll(neg.subList(0, nNeg));
    rng.shuffle(chosen);
    return chosen;
  }

  private static double[][] fitNb(double[][] xs, int[] ys, boolean allContinuous) {
    int dim = xs[0].length;
    int discreteFrom = allContinuous ? dim : Math.max(0, dim - 2);
    double[][] model = new double[2][];
    for (int label = 0; label < 2; label++) {
      int n = 0;
      for (int y : ys) {
        if (y == label) {
          n++;
        }
      }
      double[] means = new double[dim];
      double[] vars = new double[dim];
      for (int j = 0; j < discreteFrom; j++) {
        for (int i = 0; i < ys.length; i++) {
          if (ys[i] == label) {
            means[j] += xs[i][j];
          }
        }
        means[j] /= n;
        for (int i = 0; i < ys.length; i++) {
          if (ys[i] != label) {
            continue;
          }
          double diff = xs[i][j] - means[j];
          vars[j] += diff * diff;
        }
        vars[j] /= (n - 1);
        if (!(vars[j] >= VAR_FLOOR)) {
          vars[j] = VAR_FLOOR;
        }
      }
      for (int j = discreteFrom; j < dim; j++) {
        int ones = 0;
        for (int i = 0; i < ys.length; i++) {
          if (ys[i] == label && xs[i][j] >= 0.5) {
            ones++;
          }
        }
        means[j] = (ones + 1.0) / (n + 2.0);
        vars[j] = -1.0;
      }
      double[] packed = new double[1 + dim + dim];
      packed[0] = n;
      System.arraycopy(means, 0, packed, 1, dim);
      System.arraycopy(vars, 0, packed, 1 + dim, dim);
      model[label] = packed;
    }
    return model;
  }

  private static int[] predictNb(double[][] model, double[][] xs) {
    int total = (int) (model[0][0] + model[1][0]);
    int dim = (model[0].length - 1) / 2;
    int[] pred = new int[xs.length];
    for (int i = 0; i < xs.length; i++) {
      int bestLabel = 0;
      double best = Double.NEGATIVE_INFINITY;
      for (int label = 0; label < 2; label++) {
        double score = Math.log(model[label][0] / total);
        for (int j = 0; j < dim; j++) {
          double var = model[label][1 + dim + j];
          if (var < 0) {
            double p = model[label][1 + j];
            score += Math.log(xs[i][j] >= 0.5 ? p : 1.0 - p);
          } else {
            double diff = xs[i][j] - model[label][1 + j];
            score += -0.5 * (Math.log(2.0 * Math.PI * var) + diff * diff / var);
          }
        }
        if (score > best) {
          best = score;
          bestLabel = label;
        }
      }
      pred[i] = bestLabel;
    }
    return pred;
  }

  private static final class PcaModel {
    double[] mean;
    double[][] axes;
    int k;
    double kept;
  }

  private static PcaModel fitPca(double[][] xs) {
    int n = xs.length;
    int d = xs[0].length;
    double[] mean = new double[d];
    for (double[] x : xs) {
      for (int j = 0; j < d; j++) {
        mean[j] += x[j];
      }
    }
    for (int j = 0; j < d; j++) {
      mean[j] /= n;
    }
    double[][] cov = new double[d][d];
    for (double[] x : xs) {
      for (int i = 0; i < d; i++) {
        double di = x[i] - mean[i];
        for (int j = i; j < d; j++) {
          cov[i][j] += di * (x[j] - mean[j]);
        }
      }
    }
    double denom = Math.max(n - 1, 1);
    for (int i = 0; i < d; i++) {
      for (int j = i; j < d; j++) {
        cov[i][j] /= denom;
        cov[j][i] = cov[i][j];
      }
    }
    double[][] vectors = new double[d][d];
    for (int i = 0; i < d; i++) {
      vectors[i][i] = 1.0;
    }
    jacobi(cov, vectors);
    Integer[] order = new Integer[d];
    for (int i = 0; i < d; i++) {
      order[i] = i;
    }
    Arrays.sort(order, new Comparator<Integer>() {
      public int compare(Integer a, Integer b) {
        return Double.compare(cov[b][b], cov[a][a]);
      }
    });
    double total = 0.0;
    for (int i = 0; i < d; i++) {
      total += Math.max(cov[i][i], 0.0);
    }
    int k = 1;
    double acc = 0.0;
    for (int t = 0; t < d; t++) {
      acc += Math.max(cov[order[t]][order[t]], 0.0);
      k = t + 1;
      if (total <= 0 || acc / total >= 0.95) {
        break;
      }
    }
    PcaModel model = new PcaModel();
    model.mean = mean;
    model.k = k;
    model.kept = total <= 0 ? 1.0 : acc / total;
    model.axes = new double[d][k];
    for (int j = 0; j < k; j++) {
      int src = order[j];
      for (int i = 0; i < d; i++) {
        model.axes[i][j] = vectors[i][src];
      }
    }
    return model;
  }

  private static void jacobi(double[][] a, double[][] v) {
    int n = a.length;
    for (int iter = 0; iter < 80; iter++) {
      double off = 0.0;
      int p = 0;
      int q = 1;
      for (int i = 0; i < n; i++) {
        for (int j = i + 1; j < n; j++) {
          double value = Math.abs(a[i][j]);
          if (value > off) {
            off = value;
            p = i;
            q = j;
          }
        }
      }
      if (off < 1e-12) {
        break;
      }
      double app = a[p][p];
      double aqq = a[q][q];
      double apq = a[p][q];
      double tau = (aqq - app) / (2.0 * apq);
      double t = Math.signum(tau) / (Math.abs(tau) + Math.sqrt(1.0 + tau * tau));
      double c = 1.0 / Math.sqrt(1.0 + t * t);
      double s = t * c;
      a[p][p] = app - t * apq;
      a[q][q] = aqq + t * apq;
      a[p][q] = 0.0;
      a[q][p] = 0.0;
      for (int i = 0; i < n; i++) {
        if (i == p || i == q) {
          continue;
        }
        double aip = a[i][p];
        double aiq = a[i][q];
        a[i][p] = a[p][i] = c * aip - s * aiq;
        a[i][q] = a[q][i] = s * aip + c * aiq;
      }
      for (int i = 0; i < n; i++) {
        double vip = v[i][p];
        double viq = v[i][q];
        v[i][p] = c * vip - s * viq;
        v[i][q] = s * vip + c * viq;
      }
    }
  }

  private static double[][] project(PcaModel model, double[][] xs) {
    double[][] out = new double[xs.length][model.k];
    for (int i = 0; i < xs.length; i++) {
      for (int j = 0; j < model.k; j++) {
        double sum = 0.0;
        for (int t = 0; t < model.mean.length; t++) {
          sum += (xs[i][t] - model.mean[t]) * model.axes[t][j];
        }
        out[i][j] = sum;
      }
    }
    return out;
  }

  private static Node pruneUntilStop(Node root, double[][] xsVal, int[] ysVal) {
    double current = metrics(ysVal, predictTreeAll(root, xsVal)).f1;
    while (root.left != null) {
      Node link = weakestLink(root);
      if (link == null) {
        break;
      }
      Node left = link.left;
      Node right = link.right;
      int feat = link.feat;
      double thr = link.thr;
      link.left = null;
      link.right = null;
      link.feat = -1;
      double next = metrics(ysVal, predictTreeAll(root, xsVal)).f1;
      if (next + 1e-12 < current) {
        link.left = left;
        link.right = right;
        link.feat = feat;
        link.thr = thr;
        break;
      }
      current = next;
    }
    return root;
  }

  private static Node buildTree(double[][] xs, int[] ys, int[] idxs, int depth, int maxDepth, int minLeaf) {
    int n1 = 0;
    for (int index : idxs) {
      n1 += ys[index];
    }
    int n0 = idxs.length - n1;
    Node node = new Node(n1 > n0 ? 1 : 0, n0, n1);
    int n = idxs.length;
    if (depth >= maxDepth || n < 2 * minLeaf || n0 == 0 || n1 == 0) {
      return node;
    }
    double parent = 1.0 - square(n0 * 1.0 / n) - square(n1 * 1.0 / n);
    double bestGain = 0.0;
    int bestFeat = -1;
    double bestThr = 0.0;
    int dim = xs[0].length;
    for (int j = 0; j < dim; j++) {
      Integer[] order = new Integer[n];
      for (int t = 0; t < n; t++) {
        order[t] = idxs[t];
      }
      final int col = j;
      Arrays.sort(order, new Comparator<Integer>() {
        public int compare(Integer a, Integer b) {
          return Double.compare(xs[a][col], xs[b][col]);
        }
      });
      int left0 = 0;
      int left1 = 0;
      for (int t = 0; t < n - 1; t++) {
        if (ys[order[t]] == 1) {
          left1++;
        } else {
          left0++;
        }
        double leftVal = xs[order[t]][j];
        double rightVal = xs[order[t + 1]][j];
        if (leftVal == rightVal) {
          continue;
        }
        int leftN = left0 + left1;
        int rightN = n - leftN;
        if (leftN < minLeaf || rightN < minLeaf) {
          continue;
        }
        int right0 = n0 - left0;
        int right1 = n1 - left1;
        double gLeft = 1.0 - square(left0 * 1.0 / leftN) - square(left1 * 1.0 / leftN);
        double gRight = 1.0 - square(right0 * 1.0 / rightN) - square(right1 * 1.0 / rightN);
        double gain = parent - (leftN * gLeft + rightN * gRight) / n;
        if (gain > bestGain) {
          bestGain = gain;
          bestFeat = j;
          bestThr = 0.5 * (leftVal + rightVal);
        }
      }
    }
    if (bestFeat < 0) {
      return node;
    }
    int[] leftIdx = new int[n];
    int[] rightIdx = new int[n];
    int ln = 0;
    int rn = 0;
    for (int index : idxs) {
      if (xs[index][bestFeat] <= bestThr) {
        leftIdx[ln++] = index;
      } else {
        rightIdx[rn++] = index;
      }
    }
    if (ln == 0 || rn == 0) {
      return node;
    }
    node.feat = bestFeat;
    node.thr = bestThr;
    node.left = buildTree(xs, ys, Arrays.copyOf(leftIdx, ln), depth + 1, maxDepth, minLeaf);
    node.right = buildTree(xs, ys, Arrays.copyOf(rightIdx, rn), depth + 1, maxDepth, minLeaf);
    return node;
  }

  private static int predictTree(Node node, double[] x) {
    while (node.left != null) {
      if (x[node.feat] <= node.thr) {
        node = node.left;
      } else {
        node = node.right;
      }
    }
    return node.pred;
  }

  private static int[] predictTreeAll(Node node, double[][] xs) {
    int[] pred = new int[xs.length];
    for (int i = 0; i < xs.length; i++) {
      pred[i] = predictTree(node, xs[i]);
    }
    return pred;
  }

  private static int leafCount(Node node) {
    if (node.left == null) {
      return 1;
    }
    return leafCount(node.left) + leafCount(node.right);
  }

  private static int leafError(Node node) {
    if (node.left == null) {
      return Math.min(node.n0, node.n1);
    }
    return leafError(node.left) + leafError(node.right);
  }

  private static Node weakestLink(Node root) {
    Node[] best = new Node[1];
    double[] bestAlpha = new double[] {0.0};
    int[] bestLeaves = new int[1];
    boolean[] seen = new boolean[1];
    walk(root, best, bestAlpha, bestLeaves, seen);
    return best[0];
  }

  private static int[] walk(Node node, Node[] best, double[] bestAlpha, int[] bestLeaves, boolean[] seen) {
    if (node.left == null) {
      return new int[] {1, Math.min(node.n0, node.n1)};
    }
    int[] left = walk(node.left, best, bestAlpha, bestLeaves, seen);
    int[] right = walk(node.right, best, bestAlpha, bestLeaves, seen);
    int leaves = left[0] + right[0];
    int err = left[1] + right[1];
    if (leaves > 1) {
      double alpha = (Math.min(node.n0, node.n1) - err) * 1.0 / (leaves - 1);
      if (!seen[0] || alpha < bestAlpha[0] - 1e-12
          || (Math.abs(alpha - bestAlpha[0]) <= 1e-12 && leaves > bestLeaves[0])) {
        seen[0] = true;
        bestAlpha[0] = alpha;
        best[0] = node;
        bestLeaves[0] = leaves;
      }
    }
    return new int[] {leaves, err};
  }

  private static List<double[]> prunePath(Node root, double[][] xsVal, int[] ysVal) {
    List<double[]> path = new ArrayList<double[]>();
    int guard = 0;
    while (true) {
      int leaves = leafCount(root);
      Score score = metrics(ysVal, predictTreeAll(root, xsVal));
      path.add(new double[] {leaves, score.f1, score.accuracy});
      if (root.left == null || guard > 4000) {
        break;
      }
      Node target = weakestLink(root);
      if (target == null) {
        break;
      }
      target.left = null;
      target.right = null;
      target.feat = -1;
      guard++;
    }
    return path;
  }

  private static void standardizeFit(double[][] xs, double[] means, double[] scales) {
    int n = xs.length;
    int dim = xs[0].length;
    for (double[] x : xs) {
      for (int j = 0; j < dim; j++) {
        means[j] += x[j];
      }
    }
    for (int j = 0; j < dim; j++) {
      means[j] /= n;
    }
    double[] variances = new double[dim];
    for (double[] x : xs) {
      for (int j = 0; j < dim; j++) {
        double diff = x[j] - means[j];
        variances[j] += diff * diff;
      }
    }
    for (int j = 0; j < dim; j++) {
      double scale = Math.sqrt(variances[j] / n);
      scales[j] = scale > 0 ? scale : 1.0;
    }
  }

  private static double[][] applyStandard(double[][] xs, double[] means, double[] scales) {
    double[][] out = new double[xs.length][means.length];
    for (int i = 0; i < xs.length; i++) {
      for (int j = 0; j < means.length; j++) {
        out[i][j] = (xs[i][j] - means[j]) / scales[j];
      }
    }
    return out;
  }

  private static int[][] knnPredict(double[][] trainX, int[] trainY, double[][] queries, int[] ks) {
    int maxK = ks[0];
    for (int k : ks) {
      if (k > maxK) {
        maxK = k;
      }
    }
    int dim = trainX[0].length;
    int[][] preds = new int[ks.length][queries.length];
    double[] bestDist = new double[maxK];
    int[] bestY = new int[maxK];
    for (int q = 0; q < queries.length; q++) {
      if ((q & 1023) == 0) {
        tick.run();
      }
      int filled = 0;
      double limit = Double.POSITIVE_INFINITY;
      double[] query = queries[q];
      for (int i = 0; i < trainX.length; i++) {
        double dist = 0.0;
        boolean worse = false;
        double[] x = trainX[i];
        for (int j = 0; j < dim; j++) {
          double diff = query[j] - x[j];
          dist += diff * diff;
          if (dist > limit) {
            worse = true;
            break;
          }
        }
        if (worse) {
          continue;
        }
        if (filled < maxK) {
          bestDist[filled] = dist;
          bestY[filled] = trainY[i];
          filled++;
          if (filled == maxK) {
            sortNeighbors(bestDist, bestY, maxK);
            limit = bestDist[maxK - 1];
          }
        } else if (dist < limit) {
          int lo = 0;
          int hi = maxK;
          while (lo < hi) {
            int mid = (lo + hi) / 2;
            if (bestDist[mid] < dist) {
              lo = mid + 1;
            } else {
              hi = mid;
            }
          }
          for (int t = maxK - 1; t > lo; t--) {
            bestDist[t] = bestDist[t - 1];
            bestY[t] = bestY[t - 1];
          }
          bestDist[lo] = dist;
          bestY[lo] = trainY[i];
          limit = bestDist[maxK - 1];
        }
      }
      for (int kIndex = 0; kIndex < ks.length; kIndex++) {
        int k = ks[kIndex];
        int votes = 0;
        for (int i = 0; i < k; i++) {
          votes += bestY[i];
        }
        int pred;
        if (votes * 2 > k) {
          pred = 1;
        } else if (votes * 2 < k) {
          pred = 0;
        } else {
          pred = bestY[0];
        }
        preds[kIndex][q] = pred;
      }
    }
    return preds;
  }

  private static void sortNeighbors(double[] dist, int[] labels, int n) {
    for (int i = 1; i < n; i++) {
      double d = dist[i];
      int y = labels[i];
      int j = i;
      while (j > 0 && dist[j - 1] > d) {
        dist[j] = dist[j - 1];
        labels[j] = labels[j - 1];
        j--;
      }
      dist[j] = d;
      labels[j] = y;
    }
  }

  private static Score metrics(int[] truth, int[] pred) {
    Score score = new Score();
    for (int i = 0; i < truth.length; i++) {
      if (pred[i] == 1 && truth[i] == 1) {
        score.tp++;
      } else if (pred[i] == 1) {
        score.fp++;
      } else if (truth[i] == 0) {
        score.tn++;
      } else {
        score.fn++;
      }
    }
    long total = score.tp + score.fp + score.tn + score.fn;
    score.accuracy = total == 0 ? 0.0 : (score.tp + score.tn) * 1.0 / total;
    score.precision = score.tp + score.fp == 0 ? 0.0 : score.tp * 1.0 / (score.tp + score.fp);
    score.recall = score.tp + score.fn == 0 ? 0.0 : score.tp * 1.0 / (score.tp + score.fn);
    score.f1 = score.precision + score.recall == 0 ? 0.0
        : 2 * score.precision * score.recall / (score.precision + score.recall);
    return score;
  }

  private static Score meanMetrics(List<Score> items) {
    Score mean = new Score();
    for (Score item : items) {
      mean.accuracy += item.accuracy;
      mean.precision += item.precision;
      mean.recall += item.recall;
      mean.f1 += item.f1;
    }
    double n = items.size();
    mean.accuracy /= n;
    mean.precision /= n;
    mean.recall /= n;
    mean.f1 /= n;
    return mean;
  }

  private static Score scoreOf(double[] point) {
    Score score = new Score();
    score.f1 = point[1];
    return score;
  }

  private static double averageF1(List<Score> items) {
    double sum = 0.0;
    for (Score item : items) {
      sum += item.f1;
    }
    return sum / items.size();
  }

  private static String fmt(Score item) {
    return String.format(Locale.US, "准确率 %.4f  精确率 %.4f  召回率 %.4f  F1 %.4f",
        item.accuracy, item.precision, item.recall, item.f1);
  }

  private static double[][] xs(List<Row> rows) {
    double[][] out = new double[rows.size()][];
    for (int i = 0; i < rows.size(); i++) {
      out[i] = rows.get(i).x;
    }
    return out;
  }

  private static int[] ys(List<Row> rows) {
    int[] out = new int[rows.size()];
    for (int i = 0; i < rows.size(); i++) {
      out[i] = rows.get(i).y;
    }
    return out;
  }

  private static int[] range(int n) {
    int[] values = new int[n];
    for (int i = 0; i < n; i++) {
      values[i] = i;
    }
    return values;
  }

  private static int pyRound(double value) {
    double floor = Math.floor(value);
    double diff = value - floor;
    if (diff > 0.5) {
      return (int) floor + 1;
    }
    if (diff < 0.5) {
      return (int) floor;
    }
    int base = (int) floor;
    return (base & 1) == 0 ? base : base + 1;
  }

  private static double square(double value) {
    return value * value;
  }

  static List<Row> loadRows(List<String> lines, boolean labeled) {
    List<Row> rows = new ArrayList<Row>();
    String[] titles = lines.get(0).split(",", -1);
      int idCust = indexOf(titles, "CUST_ID");
      int idBad = labeled ? indexOf(titles, "bad_good") : -1;
      int idSaving = indexOf(titles, "CUST_SAVING_AMT");
      int idFina = indexOf(titles, "CUST_FINA_AMT");
      int idPri = indexOf(titles, "CUST_PRIFINA_AMT");
      int idFond = indexOf(titles, "CUST_FOND_AMT");
      int idBond = indexOf(titles, "CUST_NADEBT_AMT");
      int idYbt = indexOf(titles, "CUST_YBT_AMT");
      int idMetal = indexOf(titles, "CUST_METAL_AMT");
      int idAsset = indexOf(titles, "CUST_ASSET_AMT");
      int idDebt = indexOf(titles, "CUST_DEBT_AMT");
      int idGos = indexOf(titles, "G_OS_PRCP_SUM");
      int idLoan = indexOf(titles, "LOAN_FLAG");
      int idCred = indexOf(titles, "CRED_FLAG");
      for (int lineNo = 1; lineNo < lines.size(); lineNo++) {
        String line = lines.get(lineNo);
        if (line.isEmpty()) {
          continue;
        }
        String[] fields = line.split(",", -1);
        double asset = num(fields[idAsset]);
        double debt = num(fields[idDebt]);
        double[] x = new double[] {
            log1p(num(fields[idSaving])),
            log1p(num(fields[idFina])),
            log1p(num(fields[idPri])),
            log1p(num(fields[idFond])),
            log1p(num(fields[idBond])),
            log1p(num(fields[idYbt])),
            log1p(num(fields[idMetal])),
            log1p(asset),
            log1p(debt),
            log1p(num(fields[idGos])),
            log1p(debt / (asset + 1.0)),
            "Y".equalsIgnoreCase(fields[idLoan].trim()) ? 1.0 : 0.0,
            "Y".equalsIgnoreCase(fields[idCred].trim()) ? 1.0 : 0.0
        };
        int y = -1;
        if (labeled) {
          y = "1".equals(fields[idBad].trim()) ? 1 : 0;
        }
        rows.add(new Row(fields[idCust], x, y));
      }
    return rows;
  }

  private static double log1p(double x) {
    if (x < 0) {
      x = 0.0;
    }
    return Math.log1p(x);
  }

  private static double num(String raw) {
    String text = raw.trim();
    if (text.isEmpty()) {
      return 0.0;
    }
    return Double.parseDouble(text);
  }

  private static int indexOf(String[] titles, String name) {
    for (int i = 0; i < titles.length; i++) {
      if (name.equals(titles[i])) {
        return i;
      }
    }
    throw new IllegalArgumentException("缺少列 " + name);
  }

  private static double[] asDouble(int[] ys) {
    double[] out = new double[ys.length];
    for (int i = 0; i < ys.length; i++) {
      out[i] = ys[i];
    }
    return out;
  }

  private static int[] predictLinear(double[] w, double[][] xs, double threshold) {
    int[] pred = new int[xs.length];
    int p = xs[0].length;
    for (int i = 0; i < xs.length; i++) {
      double z = w[0];
      for (int j = 0; j < p; j++) {
        z += w[j + 1] * xs[i][j];
      }
      pred[i] = z >= threshold ? 1 : 0;
    }
    return pred;
  }

  private static double[] fitLogit(double[][] xs, double[] ys) {
    int p = xs[0].length;
    double[] w = new double[p + 1];
    int n = xs.length;
    double lr = 0.8;
    for (int epoch = 0; epoch < 25; epoch++) {
      double[] grad = new double[p + 1];
      for (int i = 0; i < n; i++) {
        double z = w[0];
        for (int j = 0; j < p; j++) {
          z += w[j + 1] * xs[i][j];
        }
        double err = sigmoid(z) - ys[i];
        grad[0] += err;
        for (int j = 0; j < p; j++) {
          grad[j + 1] += err * xs[i][j];
        }
      }
      w[0] -= lr * grad[0] / n;
      for (int j = 0; j < p; j++) {
        w[j + 1] -= lr * grad[j + 1] / n;
      }
      lr *= 0.98;
    }
    return w;
  }

  private static double sigmoid(double z) {
    if (z >= 0) {
      double e = Math.exp(-z);
      return 1.0 / (1.0 + e);
    }
    double e = Math.exp(z);
    return e / (1.0 + e);
  }

  private static double[] fitLpm(double[][] xs, double[] ys) {
    int p = xs[0].length;
    int dim = p + 1;
    double[][] a = new double[dim][dim];
    double[] b = new double[dim];
    for (int t = 0; t < xs.length; t++) {
      for (int i = 0; i < dim; i++) {
        double left = i == 0 ? 1.0 : xs[t][i - 1];
        b[i] += left * ys[t];
        for (int j = 0; j < dim; j++) {
          double right = j == 0 ? 1.0 : xs[t][j - 1];
          a[i][j] += left * right;
        }
      }
    }
    for (int i = 1; i < dim; i++) {
      a[i][i] += 1e-4;
    }
    return solve(a, b);
  }

  private static double[] solve(double[][] a, double[] b) {
    int n = b.length;
    double[][] m = new double[n][n + 1];
    for (int i = 0; i < n; i++) {
      System.arraycopy(a[i], 0, m[i], 0, n);
      m[i][n] = b[i];
    }
    for (int col = 0; col < n; col++) {
      int pivot = col;
      double best = Math.abs(m[col][col]);
      for (int r = col + 1; r < n; r++) {
        double value = Math.abs(m[r][col]);
        if (value > best) {
          best = value;
          pivot = r;
        }
      }
      double[] tmp = m[col];
      m[col] = m[pivot];
      m[pivot] = tmp;
      double div = m[col][col];
      if (Math.abs(div) < 1e-12) {
        continue;
      }
      for (int j = col; j <= n; j++) {
        m[col][j] /= div;
      }
      for (int r = 0; r < n; r++) {
        if (r == col) {
          continue;
        }
        double factor = m[r][col];
        for (int j = col; j <= n; j++) {
          m[r][j] -= factor * m[col][j];
        }
      }
    }
    double[] answer = new double[n];
    for (int i = 0; i < n; i++) {
      answer[i] = m[i][n];
    }
    return answer;
  }

}
