package com.ditkay.kafkaShareGroupConsumer.producer;

import com.github.javafaker.Faker;
import lombok.AllArgsConstructor;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
//@EnableScheduling
@AllArgsConstructor
public class PaymentProducer {
    private KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedRate = 5000)
    public void sendMessage() {
        Faker faker = new Faker();
        // PaymentEvent paymentEvent = PaymentEvent.builder()
        // .id(faker.number().numberBetween(1, 100))
        // .name(faker.name().firstName())
        // .build();

        kafkaTemplate.send("payment-processing", faker.name().firstName());
    }
}
