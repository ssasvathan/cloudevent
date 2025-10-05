package com.example.cloud.event.spring_events.utils;

import jakarta.annotation.PostConstruct;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import com.example.cloud.event.spring_events.streams.TopicBootstrapper;

@Component("topicProvider")
public class TopicProvider {

    @Value("${asyscapi.spec}")
    String specPath;

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrap;

    private AsyncApiSpec spec;
    private String[] subscribeTopics;

    @PostConstruct
    public void init() throws ExecutionException, InterruptedException {
        this.spec = AsyncApiSpec.load(specPath);

        // Make sure topics exist (creates if missing; partition count from spec)
        try (TopicBootstrapper tb = new TopicBootstrapper(bootstrap, spec)) {
            tb.ensureAllChannelsExist();
        }

        // Build subscribe topic list (binary + structured)
        var topics = spec.toTopics();
        var list = new ArrayList<String>(topics.binarySubs());
        list.addAll(topics.structuredSubs());
        this.subscribeTopics = list.toArray(String[]::new);

        // Load PII fields (from your payload schema name)
        Set<String> pii = spec.piiFields("OrderCreated");
        PiiMasker.setPiiFields(pii);
    }

    /** Used by SpEL in @KafkaListener */
    public String[] getSubscribeTopics() {
        return subscribeTopics;
    }
}
