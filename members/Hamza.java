import java.io.IOException;
import java.util.Locale;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

// Hamza (Member 2): driver and mapper
// Average IMDb rating of each genre, for movies and for TV shows
class ARDriver {

    public static class RatingMapper extends Mapper<LongWritable, Text, Text, Text> {

        // column positions in mds.csv
        private static final int GENRE = 4;
        private static final int TYPE = 9;
        private static final int RATING = 11;

        // split on commas that are not inside double quotes
        private static final String CSV_COMMA = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

        /**
         * Called once for every line of mds.csv.
         * 1. Skips the header line (byte offset 0).
         * 2. Splits the line into columns on commas that are outside double quotes.
         * 3. Takes the first genre only ("Drama, Romance" becomes "Drama").
         * 4. Skips the title if it has no genre or no rating.
         * 5. Renames the type "TV Show" to "TV" and cuts the rating "7.8/10" to "7.8".
         * 6. Emits key "type, genre" and value "score,1", e.g. "Movie, Drama" -> "7.8,1".
         */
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

    /**
     * Entry point of the job. Checks that an input and an output path were given,
     * sets the output separator to ", ", creates the job, plugs in the mapper,
     * combiner and reducer, sets the input and output paths, runs the job and
     * exits with 0 on success or 1 on failure.
     */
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
