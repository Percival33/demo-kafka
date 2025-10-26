package org.jarcin.demokafka.kafkaservice.admin;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.kafka.core.KafkaAdmin;

import org.apache.kafka.clients.admin.NewTopic;

@Service
@RequiredArgsConstructor
public class CreateTopicOnStartupService {
    private final KafkaAdmin kafkaAdmin;
    public void createTopicIfNotExists() {
        kafkaAdmin.createOrModifyTopics(new NewTopic("chat", 1, (short) 1));
    }
}
