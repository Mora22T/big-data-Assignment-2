import java.io.IOException;
import java.util.Locale;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

// Average IMDb rating of each genre, for movies and for TV shows
public class ARDriver {

    public static class RatingMapper extends Mapper<LongWritable, Text, Text, Text> {

        // column positions in mds.csv
        private static final int GENRE = 4;
        private static final int TYPE = 9;
        private static final int RATING = 11;

        // split on commas that are not inside double quotes
        private static final String CSV_COMMA = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            // the first line of the file is the header
            if (key.get() == 0) {
                return;
            }

            String[] columns = value.toString().split(CSV_COMMA, -1);

            // "Drama, Romance" is quoted in the CSV, we only need Drama
            String genre = columns[GENRE].replace("\"", "").split(",")[0].trim();
            String rating = columns[RATING].trim();

            // no genre: excluded. no rating: nothing to add to the average
            if (genre.isEmpty() || genre.equalsIgnoreCase("null") || rating.isEmpty()) {
                return;
            }

            String type = columns[TYPE].equals("TV Show") ? "TV" : columns[TYPE];
            String score = rating.split("/")[0]; // "7.8/10" -> "7.8"

            context.write(new Text(type + ", " + genre), new Text(score + ",1"));
        }
    }

    // Sends sum and count, not the average, because the average of averages is wrong
    public static class RatingCombiner extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            double sum = 0;
            int count = 0;
            for (Text value : values) {
                String[] parts = value.toString().split(",");
                sum += Double.parseDouble(parts[0]);
                count += Integer.parseInt(parts[1]);
            }
            context.write(key, new Text(sum + "," + count));
        }
    }

    public static class RatingReducer extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            double sum = 0;
            int count = 0;
            for (Text value : values) {
                String[] parts = value.toString().split(",");
                sum += Double.parseDouble(parts[0]);
                count += Integer.parseInt(parts[1]);
            }
            context.write(key, new Text(String.format(Locale.US, "%.1f", sum / count)));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: ARDriver <input path> <output path>");
            System.exit(1);
        }

        Configuration conf = new Configuration();
        // default separator is a tab, the assignment wants "Movie, Drama, 7.8"
        conf.set("mapreduce.output.textoutputformat.separator", ", ");

        Job job = Job.getInstance(conf, "Average rating per genre");
        job.setJarByClass(ARDriver.class);

        job.setMapperClass(RatingMapper.class);
        job.setCombinerClass(RatingCombiner.class);
        job.setReducerClass(RatingReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
