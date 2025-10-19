package com.ditkay.kafkaShareGroupConsumer.service;

import com.ditkay.kafkaShareGroupConsumer.exception.PaymentProcessingException;
import com.ditkay.kafkaShareGroupConsumer.exception.PaymentServiceUnavailableException;
import com.ditkay.kafkaShareGroupConsumer.model.PaymentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Random;

@Service
public class ProcessPaymentImpl implements ProcessPayment {

  private static final Logger log = LoggerFactory.getLogger(ProcessPaymentImpl.class);

  private final Random random = new Random();

  @Override
  public void process(PaymentEvent event) {
    log.info("Processing payment event: {}", event);

    // Randomly decide whether to succeed or fail
    // 70% chance of success, 30% chance of failure
    if (random.nextDouble() < 0.7) {
      // Simulate successful processing
      simulateProcessingDelay();
      log.info("Payment processed successfully for event: {}", event);
    } else {
      // Randomly choose between different types of exceptions
      double exceptionType = random.nextDouble();

      if (exceptionType < 0.5) {
        // 50% of failures are service unavailable (retryable)
        log.error("Payment service unavailable for event: {}", event);
        throw new PaymentServiceUnavailableException("Payment service is temporarily unavailable");
      } else {
        // 50% of failures are processing errors (non-retryable)
        log.error("Payment processing failed for event: {}", event);
        throw new PaymentProcessingException("Payment processing failed due to invalid data");
      }
    }
  }

  private void simulateProcessingDelay() {
    try {
      // Simulate processing time between 100-500ms
      Thread.sleep(100 + random.nextInt(400));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log.warn("Processing was interrupted");
    }
  }
}
