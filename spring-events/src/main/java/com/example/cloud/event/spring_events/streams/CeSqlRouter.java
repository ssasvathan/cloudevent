package com.example.cloud.event.spring_events.streams;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.example.cloud.event.spring_events.utils.AsyncApiSpec;

import io.cloudevents.CloudEvent;
import io.cloudevents.kafka.CloudEventDeserializer;
import jakarta.annotation.PostConstruct;

@Component
public class CeSqlRouter {

    @Autowired
    private KafkaTemplate<String, CloudEvent> kafkaTemplate;

    @Value("${asyscapi.spec}")
    private String asycApiSpec;

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrap;

    private String topic;

    @PostConstruct
    public void init() throws ExecutionException, InterruptedException {
        AsyncApiSpec spec = AsyncApiSpec.load(asycApiSpec);
        // pick the first publish topic (here it's wm.orders.order_created.v1)
        this.topic = spec.publishTopics().get(0);

        try (TopicBootstrapper tb = new TopicBootstrapper(bootstrap, spec)) {
            tb.ensureAllChannelsExist();
        }

        var in = new Properties();
        in.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        in.put(ConsumerConfig.GROUP_ID_CONFIG, "orders-router");
        in.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        in.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        in.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, CloudEventDeserializer.class.getName());

        var out = new Properties();
        out.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        out.put(ProducerConfig.ACKS_CONFIG, "all");
        out.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        out.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "io.cloudevents.kafka.CloudEventSerializer");

        try (var c = new KafkaConsumer<String, CloudEvent>(in);
                var p = new KafkaProducer<String, CloudEvent>(out)) {
            c.subscribe(List.of("wm.orders.order_created.v1"));

            while (true) {
                for (var rec : c.poll(Duration.ofSeconds(1))) {
                    CloudEvent e = rec.value();
                    if (e == null)
                        continue;

                    p.send(new ProducerRecord<>("wm.orders.buy.v1", e));
                    p.send(new ProducerRecord<>("wm.orders.sell.v1", e));
                }
            }
        }

    }

    @KafkaListener(topics = "#{@ceSqlRouter.getTopic}", containerFactory = "kafkaListenerContainerFactory")
    public void orderRouterListner(ConsumerRecord<String, CloudEvent> rec,
            @Header(org.springframework.kafka.support.KafkaHeaders.RECEIVED_TOPIC) String topic) {
        kafkaTemplate.send("wm.orders.buy.v1", rec.value());
        kafkaTemplate.send("wm.orders.sell.v1", rec.value());
    }

    public String getTopic() {
        return topic;
    }
}
