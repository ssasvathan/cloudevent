package com.example.cloud.event.spring_events.streams;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.example.cloud.event.spring_events.utils.AsyncApiSpec;
import com.example.cloud.event.spring_events.utils.TraceUtil;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.core.data.BytesCloudEventData;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class OrderProducer {

  @Autowired
  private KafkaTemplate<String, CloudEvent> kafkaTemplate;

  @Value("${asyscapi.spec}")
  private String asycApiSpec;

  @Value("${spring.kafka.bootstrap-servers}")
  String bootstrap;

  private String orderTopic;

  @PostConstruct
  public void init() throws ExecutionException, InterruptedException {
    AsyncApiSpec spec = AsyncApiSpec.load(asycApiSpec);
    // pick the first publish topic (here it's wm.orders.order_created.v1)
    this.orderTopic = spec.publishTopics().get(0);

    try (TopicBootstrapper tb = new TopicBootstrapper(bootstrap, spec)) {
      tb.ensureAllChannelsExist();
    }
  }

  public void produce() throws Exception {

    try {
      for (int i = 0; i < 4; i++) {

        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8);
        String side = (i % 2 == 0) ? "BUY" : "SELL";
        // Business entity
        // Your domain payload (JSON)
        String payloadJson = """
            {"orderId":"%s","customerId":"C-1122","customerEmail":"alice@example.com","symbol":"RY.TO","qty":100,"side":"%s"}
            """
            .formatted(orderId, side);
        var data = BytesCloudEventData.wrap(payloadJson.getBytes(StandardCharsets.UTF_8));
        var schemaUri = URI
            .create("http://localhost:8081/apis/registry/v2/groups/orders/artifacts/order-created-v1/versions/1");

        CloudEvent event = CloudEventBuilder.v1()
            .withId(UUID.randomUUID().toString())
            .withType("wm.orders.order_created.v1")
            .withSource(URI.create("https://wm.example/orders"))
            .withSubject("order/" + orderId)
            .withTime(OffsetDateTime.now())
            .withDataContentType("application/json")
            .withData(data)
            .withDataSchema(schemaUri) // <-- link to registry
            .withExtension("partitionkey", orderId)
            .withExtension("traceparent", TraceUtil.generateTraceparent()) // helper builds W3C header
            .build();

        log.info("Publishing payload: " + payloadJson);
        this.publish(orderTopic, event);
      }

    } catch (Exception e) {
      throw e;
    }
  }

  public void publish(String topic, CloudEvent event) {
    kafkaTemplate.send(topic, event);
  }
}
