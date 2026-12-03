#!/usr/bin/env bash
# 编译并用本地 Spark 跑实验四。机器只有约 4GB 内存和 1 个 CPU，不上 YARN。
set -euo pipefail
cd "$(dirname "$0")"
BASE="$(pwd)"
SPARK_HOME="${SPARK_HOME:-$HOME/spark-3.5.10-bin-hadoop3}"
if [[ ! -x "$SPARK_HOME/bin/spark-submit" ]]; then
  echo "找不到 Spark：$SPARK_HOME" >&2
  exit 1
fi
export SPARK_HOME
export PATH="$SPARK_HOME/bin:$PATH"
unset HADOOP_CONF_DIR || true
unset YARN_CONF_DIR || true

mkdir -p "$BASE/output" "$BASE/screenshots"
rm -rf "$BASE/target/classes"
mkdir -p "$BASE/target/classes"
# 本机没有单独的 scalac。Spark 3.5.10 自带 Scala 2.12.18，用它的编译器。
CP="$(find "$SPARK_HOME/jars" -name '*.jar' | paste -sd: -)"
java -cp "$CP" scala.tools.nsc.Main \
  -classpath "$CP" \
  -encoding UTF-8 \
  -d "$BASE/target/classes" \
  "$BASE"/src/*.scala
jar --create --file "$BASE/target/exp4.jar" \
  --main-class edu.fin.exp4.Exp4Driver \
  -C "$BASE/target/classes" .

EVENT_DIR="${EVENT_DIR:-$HOME/exp4-spark-events}"
rm -rf "$EVENT_DIR"
mkdir -p "$EVENT_DIR"

"$SPARK_HOME/bin/spark-submit" \
  --class edu.fin.exp4.Exp4Driver \
  --master "local[1]" \
  --driver-memory 1200m \
  --conf spark.driver.host=127.0.0.1 \
  --conf spark.driver.bindAddress=127.0.0.1 \
  --conf "spark.driver.extraJavaOptions=-Dfile.encoding=UTF-8 -Djava.net.preferIPv4Stack=true" \
  --conf spark.hadoop.fs.defaultFS=file:/// \
  --conf spark.ui.port=4040 \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=file://${EVENT_DIR}" \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.default.parallelism=2 \
  --conf spark.ui.showConsoleProgress=true \
  "$BASE/target/exp4.jar" \
  "$BASE"
