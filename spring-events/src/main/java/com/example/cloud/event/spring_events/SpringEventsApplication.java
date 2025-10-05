package com.example.cloud.event.spring_events;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.PropertySource;

import com.example.cloud.event.spring_events.streams.OrderProducer;

@SpringBootApplication
@ComponentScan
@PropertySource("classpath:application.yml")
public class SpringEventsApplication {

	@Autowired
	private OrderProducer orderProducer;

	public static void main(String[] args) {
		SpringApplication.run(SpringEventsApplication.class, args);
	}

	@Bean
	public CommandLineRunner startup() {

		return args -> {
			while (true) {
				orderProducer.produce();
				Thread.sleep(30000);
			}

		};

	}
}
