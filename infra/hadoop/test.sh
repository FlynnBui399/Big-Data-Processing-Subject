#!/bin/bash
set -euo pipefail

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
demo="/user/$HADOOP_USER/demo/${scratch##*/}"

printf 'Hello World\n' > "$scratch/file1.txt"
printf 'Hello Hadoop\n' > "$scratch/file2.txt"
hdfs dfs -mkdir -p "$demo/input"
hdfs dfs -put "$scratch/file1.txt" "$scratch/file2.txt" "$demo/input/"

examples=( "$HADOOP_HOME"/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar )
hadoop jar "${examples[0]}" wordcount "$demo/input" "$demo/output"

printf 'Hadoop\t1\nHello\t2\nWorld\t1\n' > "$scratch/expected"
hdfs dfs -cat "$demo/output/part-r-00000" | tee "$scratch/actual"
diff -u "$scratch/expected" "$scratch/actual"
printf 'Đầu ra WordCount tại %s/output\n' "$demo"
