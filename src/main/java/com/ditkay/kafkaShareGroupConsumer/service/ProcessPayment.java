package com.ditkay.kafkaShareGroupConsumer.service;

import com.ditkay.kafkaShareGroupConsumer.model.PaymentEvent;

public interface ProcessPayment {
    void process(PaymentEvent event);
}
