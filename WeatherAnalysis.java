package ma.enset.KafkaFinalProject;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;

import java.util.Properties;

public class WeatherAnalysis {

    public static void main(String[] args) {
        // --- 1. Configure the Kafka Streams Application ---
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "weather-analysis-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        // --- 2. Build the Stream Topology ---
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> sourceStream = builder.stream("weather-data");

        KStream<String, String> highTempStream = sourceStream.filter((key, value) -> {
            try {
                String[] parts = value.split(",");
                double temperature = Double.parseDouble(parts[1]);
                return temperature > 30.0;
            } catch (Exception e) {
                return false;
            }
        });

        KStream<String, String> fahrenheitStream = highTempStream.mapValues(value -> {
            String[] parts = value.split(",");
            double celsius = Double.parseDouble(parts[1]);
            double fahrenheit = (celsius * 9 / 5) + 32;
            return String.format("%s,%.2f,%s", parts[0], fahrenheit, parts[2]);
        });

        KGroupedStream<String, String> groupedByStation = fahrenheitStream
                .groupBy((key, value) -> value.split(",")[0]);

        KTable<String, String> stationAggregates = groupedByStation.aggregate(
                () -> "0.0,0.0,0", // Initializer: sum_temp,sum_humidity,count
                (station, newValue, aggregate) -> {
                    String[] newParts = newValue.split(",");
                    double newTemp = Double.parseDouble(newParts[1]);
                    double newHumidity = Double.parseDouble(newParts[2]);

                    String[] aggParts = aggregate.split(",");
                    double sumTemp = Double.parseDouble(aggParts[0]) + newTemp;
                    double sumHumidity = Double.parseDouble(aggParts[1]) + newHumidity;
                    int count = Integer.parseInt(aggParts[2]) + 1;

                    return String.format("%.2f,%.2f,%d", sumTemp, sumHumidity, count);
                },
                Materialized.with(Serdes.String(), Serdes.String())
        );

        KTable<String, String> finalAverages = stationAggregates.mapValues(value -> {
            String[] parts = value.split(",");
            double sumTemp = Double.parseDouble(parts[0]);
            double sumHumidity = Double.parseDouble(parts[1]);
            int count = Integer.parseInt(parts[2]);
            if (count == 0) return "No data";
            double avgTemp = sumTemp / count;
            double avgHumidity = sumHumidity / count;
            return String.format("Température Moyenne = %.2f°F, Humidité Moyenne = %.1f%%", avgTemp, avgHumidity);
        });

        finalAverages.toStream().to("station-averages", Produced.with(Serdes.String(), Serdes.String()));

        // --- 3. Start the Kafka Streams Application ---
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        System.out.println("Starting Weather Analysis Kafka Streams Application...");
        streams.start();
    }
}