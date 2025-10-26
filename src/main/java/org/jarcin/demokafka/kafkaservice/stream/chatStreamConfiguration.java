package org.jarcin.demokafka.kafkaservice.stream;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.jarcin.demokafka.kafkaservice.admin.CreateTopicOnStartupService;
import org.json.JSONException;
import org.json.JSONObject;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.KafkaStreamsConfiguration;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.kafka.streams.StreamsConfig.*;

@Configuration
@EnableKafka
@EnableKafkaStreams
@Slf4j
public class chatStreamConfiguration {
    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    KafkaStreamsConfiguration kafkaStreamsConfiguration() {
        log.info("Kafka Streams Configuration initialized");
        return new KafkaStreamsConfiguration(Map.of(
                APPLICATION_ID_CONFIG, "chat-stream-app",
                BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName(),
                DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName()
        ));
    }

    @Bean
    public KStream<String, String> topologyBuilder(StreamsBuilder streamsBuilder,
                                                   CreateTopicOnStartupService createTopicOnStartupService) {
        createTopicOnStartupService.createTopicIfNotExists();
        KStream<String, String> stream = streamsBuilder.stream("chat",
                Consumed.with(Serdes.String(), Serdes.String()));
        AtomicInteger sum = new AtomicInteger();

        KStream<String, String> stream1 = stream.filter((key, value) -> {
            try {
                JSONObject json = new JSONObject(value);
                String message = json.getString("message");
                Integer.parseInt(message);
                return true;
            } catch (NumberFormatException e) {
                log.error("Failed to parse message as integer: {}", value, e);
                return false;
            } catch (JSONException e) {
                log.error("Failed to parse JSON: {}", value, e);
                return false;
            }
        }).mapValues((key, value) -> {
            JSONObject json = new JSONObject(value);
            String message = json.getString("message");

            int messageValue = Integer.parseInt(message);
            sum.addAndGet(messageValue);
            json.put("message", "Adding to sum: %s, current sum: %d".formatted(message, sum.get()));
            return json.toString();
        });

        stream1.to("chat-sum");
        return stream1;
    }
}
