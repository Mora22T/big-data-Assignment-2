# Big Data Assignment 2

CSCI 461, Introduction to Big Data, Nile University, Fall 2026.

MongoDB queries and a Hadoop MapReduce job on a dataset of 1401 movies and TV shows (`mds.json`).

| File | What it is |
|---|---|
| `submission/mDBQ.txt` | MongoDB queries: indexing, logical operators, aggregation |
| `submission/mDBR.txt` | Query results |
| `json_to_csv.py` | Converts `mds.json` to `mds.csv` |
| `project/` | Maven project with `ARDriver.java` (driver, mapper, combiner, reducer) |
| `submission/part-r-00000` | Job output: average rating per type and first genre |

## Run the MapReduce job

```
python json_to_csv.py
cd project && mvn package
```

Copy `mds.csv` and `target/assignment2-1.0.jar` to the Hadoop container, then run there:

```
hdfs dfs -mkdir -p /assignment2/input
hdfs dfs -put mds.csv /assignment2/input/
hadoop jar assignment2-1.0.jar ARDriver /assignment2/input/mds.csv /assignment2/output
hdfs dfs -cat /assignment2/output/part-r-00000
```

Titles with no genre or no rating are skipped.
