# Converts mds.json to mds.csv (run it from the folder that has mds.json)
import csv
import json

with open("mds.json", encoding="utf-8") as f:
    movies = json.load(f)

with open("mds.csv", "w", encoding="utf-8", newline="") as f:
    # "\n" because a Windows "\r\n" would leave a stray \r on every line in HDFS
    writer = csv.DictWriter(f, fieldnames=movies[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(movies)

print(len(movies), "records written to mds.csv")
