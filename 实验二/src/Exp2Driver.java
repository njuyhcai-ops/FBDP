package edu.fin.exp2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/** 按顺序跑实验二的五个任务。 */
public class Exp2Driver extends Configured implements Tool {

  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 3) {
      return 2;
    }
    String train = args[0];
    String test = args[1];
    Path base = new Path(args[2]);
    Configuration conf = getConf();

    Path task1 = new Path(base, "task1");
    Path task2 = new Path(base, "task2");
    Path task3 = new Path(base, "task3");
    Path task4 = new Path(base, "task4");
    Path task5 = new Path(base, "task5");

    System.out.println("开始任务一：");
    if (!Task1OrgStats.run(conf, train, task1.toString())) {
      return 1;
    }
    System.out.println("开始任务二：");
    if (!Task2AvgSplit.run(conf, train, task1.toString(), task2.toString())) {
      return 1;
    }
    System.out.println("开始任务三：");
    if (!Task3Quartile.run(conf, train, task3.toString())) {
      return 1;
    }
    System.out.println("开始任务四：");
    if (!Task4AssetStructure.run(conf, train, task3.toString(), task4.toString())) {
      return 1;
    }
    System.out.println("开始任务五：");
    JobConf.delete(conf, new Path(base, "task5_model"));
    JobConf.delete(conf, new Path(base, "task5_eval"));
    JobConf.delete(conf, new Path(base, "task5_strategies"));
    if (!Task5.run(conf, train, test, task5.toString(), new Path(base, "task5_compare").toString())) {
      return 1;
    }
    return 0;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new Configuration(), new Exp2Driver(), args));
  }
}
