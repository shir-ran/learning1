package com.example.orderservice.order;

import com.example.orderservice.config.KafkaTopicConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.OffsetOutOfRangeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

@Component
@ConditionalOnProperty(name = "replay.enabled", havingValue = "true")
public class OrderReplayJob {

    private static final String TOPIC = KafkaTopicConfig.ORDERS_CREATED_TOPIC;
    private static final Duration KAFKA_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration REPLAY_TIMEOUT = Duration.ofSeconds(45);

    private final KafkaProperties kafkaProperties;
    private final OrderReplayService replayService;
    private final String replaySchema;
    private final ObjectMapper objectMapper;
    private final ReentrantLock runLock = new ReentrantLock();

    public OrderReplayJob(KafkaProperties kafkaProperties, OrderReplayService replayService, ObjectMapper objectMapper,
                          @Value("${replay.schema:session17_replay}") String replaySchema) {
        this.kafkaProperties = kafkaProperties;
        this.replayService = replayService;
        this.replaySchema = replaySchema;
        this.objectMapper = objectMapper;
    }

    public Result run(OrderReplayRequest request) {
        if (!replaySchema.equals(request.schema()) || "public".equals(request.schema())
                || request.processedEventTable().equals(request.projectionTable())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Choose two distinct tables in the " + replaySchema + " schema");
        }
        if (!runLock.tryLock()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "An order replay is already running");
        }

        try {
            return runWithConsumer(request);
        } finally {
            runLock.unlock();
        }
    }

    private Result runWithConsumer(OrderReplayRequest request) {
        Map<String, Object> properties = new HashMap<>(kafkaProperties.buildConsumerProperties());
        properties.remove(ConsumerConfig.GROUP_ID_CONFIG);
        properties.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");

        try (var consumer = new KafkaConsumer<>(properties, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            return replay(consumer, request);
        } catch (OffsetOutOfRangeException e) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Kafka retention advanced during replay; check the available offsets", e);
        } catch (TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT,
                    "Replay timed out; retry with the same two tables to skip previously applied events", e);
        }
    }

    private Result replay(KafkaConsumer<byte[], byte[]> consumer, OrderReplayRequest request) {
        Set<Integer> availablePartitions = consumer.partitionsFor(TOPIC, KAFKA_TIMEOUT).stream()
                .map(PartitionInfo::partition)
                .collect(Collectors.toSet());
        if (!availablePartitions.containsAll(request.cutoffOffsets().keySet())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown partition for " + TOPIC);
        }

        Map<TopicPartition, Long> cutoffs = new HashMap<>();
        request.cutoffOffsets().forEach((partition, offset) -> cutoffs.put(new TopicPartition(TOPIC, partition), offset));
        Map<TopicPartition, Long> starts = consumer.beginningOffsets(cutoffs.keySet(), KAFKA_TIMEOUT);
        Map<TopicPartition, Long> ends = consumer.endOffsets(cutoffs.keySet(), KAFKA_TIMEOUT);
        Set<TopicPartition> remaining = new HashSet<>();
        cutoffs.forEach((partition, cutoff) -> {
            long start = starts.get(partition);
            long end = ends.get(partition);
            if (cutoff < start || cutoff > end) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "Cutoff for partition %d must be between earliest %d and end %d"
                                .formatted(partition.partition(), start, end));
            }
            if (start < cutoff) {
                remaining.add(partition);
            }
        });

        consumer.assign(remaining);
        remaining.forEach(partition -> consumer.seek(partition, starts.get(partition)));

        long recordsRead = 0;
        long rowsInserted = 0;
        long deadline = System.nanoTime() + REPLAY_TIMEOUT.toNanos();
        while (!remaining.isEmpty()) {
            checkDeadline(deadline);
            var records = consumer.poll(Duration.ofMillis(500));
            for (var record : records) {
                var partition = new TopicPartition(record.topic(), record.partition());
                if (record.offset() < cutoffs.get(partition)) {
                    checkDeadline(deadline);
                    recordsRead++;
                    if (replayService.apply(readEvent(record), request)) {
                        rowsInserted++;
                    }
                }
            }

            // A poll can move past the cutoff, including across gaps in offsets.
            var completed = remaining.stream()
                    .filter(partition -> consumer.position(partition, KAFKA_TIMEOUT) >= cutoffs.get(partition))
                    .toList();
            consumer.pause(completed);
            remaining.removeAll(completed);
        }
        return new Result(recordsRead, rowsInserted, request.cutoffOffsets());
    }

    private void checkDeadline(long deadline) {
        if (System.nanoTime() >= deadline) {
            throw new TimeoutException("Replay window did not finish in time");
        }
    }

    private OrderCreated readEvent(ConsumerRecord<byte[], byte[]> record) {
        try {
            return objectMapper.readValue(record.value(), OrderCreated.class);
        } catch (IOException | IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,
                    "Cannot read OrderCreated at partition %d offset %d".formatted(record.partition(), record.offset()), e);
        }
    }

    public record Result(long recordsRead, long rowsInserted, Map<Integer, Long> cutoffOffsets) {
    }
}
