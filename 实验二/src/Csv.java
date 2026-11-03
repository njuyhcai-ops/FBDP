package edu.fin.exp2;

import java.math.BigDecimal;
import java.math.RoundingMode;

public final class Csv {
  public static final String[] TIER_NAMES = {"低资产", "中等资产", "较高资产", "高资产"};
  public static final String[] ASSET_NAMES = {"存款", "理财", "私人理财", "基金", "国债", "银保通", "贵金属"};

  private Csv() {}

  public static String clean(String line) {
    return line.replace("\r", "").trim();
  }

  public static boolean isHeader(String line) {
    return line.startsWith("CUST_ID");
  }

  public static String[] fields(String line) {
    return clean(line).split(",", -1);
  }

  public static double num(String raw) {
    return Double.parseDouble(raw);
  }

  public static long cents(String raw) {
    return Math.round(num(raw) * 100.0);
  }

  public static long moneyToCents(String raw) {
    return new BigDecimal(raw).movePointRight(2).setScale(0, RoundingMode.HALF_UP).longValue();
  }

  public static String money(long cents) {
    return BigDecimal.valueOf(cents).movePointLeft(2).setScale(2, RoundingMode.UNNECESSARY).toPlainString();
  }

  /**
   * 左闭右开，最高一档包含上界。
   * 低资产 &lt; Q25，中等资产 [Q25, Q50)，较高资产 [Q50, Q75)，高资产 &gt;= Q75。
   */
  public static int tier(double asset, double q25, double q50, double q75) {
    if (asset < q25) {
      return 0;
    }
    if (asset < q50) {
      return 1;
    }
    if (asset < q75) {
      return 2;
    }
    return 3;
  }

  public static double[] parseQuartileLine(String line) {
    String[] parts = line.trim().split("\t");
    return new double[] {
        Double.parseDouble(parts[0].substring(4)),
        Double.parseDouble(parts[1].substring(4)),
        Double.parseDouble(parts[2].substring(4))
    };
  }
}
