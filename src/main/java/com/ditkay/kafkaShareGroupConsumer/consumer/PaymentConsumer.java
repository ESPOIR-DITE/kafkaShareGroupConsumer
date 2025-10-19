package com.ditkay.kafkaShareGroupConsumer.consumer;

import com.ditkay.kafkaShareGroupConsumer.exception.PaymentServiceUnavailableException;
import com.ditkay.kafkaShareGroupConsumer.model.PaymentEvent;
import com.ditkay.kafkaShareGroupConsumer.service.ProcessPayment;
import com.ditkay.kafkaShareGroupConsumer.service.ProcessPaymentImpl;
import com.ditkay.kafkaShareGroupConsumer.util.ConsumerValidatorUtil;
import lombok.AllArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.ShareAcknowledgment;
import org.springframework.stereotype.Component;

@Component
@AllArgsConstructor
public class PaymentConsumer {
    private final ProcessPaymentImpl paymentService;

    @KafkaListener(topics = "payment-processing", groupId = "payment-processors", containerFactory = "explicitShareKafkaListenerContainerFactory")
    public void processPayment(PaymentEvent event,
            ShareAcknowledgment acknowledgment) {
        try {
            if (!ConsumerValidatorUtil.isValid(event)) {
                // Permanently reject invalid events
                acknowledgment.reject();
                return;
            }

            paymentService.process(event);
            acknowledgment.acknowledge();

        } catch (PaymentServiceUnavailableException e) {
            // Release for retry with another consumer
            acknowledgment.release();
        } catch (Exception e) {
            // Don't retry unrecoverable errors
            acknowledgment.reject();
        }
    }
}
