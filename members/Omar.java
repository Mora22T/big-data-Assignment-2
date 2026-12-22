import java.io.IOException;
import java.util.Locale;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

// Omar (Member 3): combiner and reducer
// Sends sum and count, not the average, because the average of averages is wrong
class RatingCombiner extends Reducer<Text, Text, Text, Text> {

    /**
     * Runs on each mapper's output before it is sent to the reducer.
     * Adds up the scores and the counts of one key ("type, genre") and emits
     * "sum,count", e.g. "7.8,1" and "6.2,1" become "14.0,2".
     * It sends sum and count, not an average, so the reducer can still compute
     * a correct overall average. Its output format matches the mapper's output.
     */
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

class RatingReducer extends Reducer<Text, Text, Text, Text> {

    /**
     * Receives all "sum,count" values of one key ("type, genre").
     * Adds up all the sums and all the counts, divides sum by count and writes
     * the average rating with one decimal place, e.g. "Movie, Drama, 7.8".
     */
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
