package com.ditkay.kafkaShareGroupConsumer.util;

import com.ditkay.kafkaShareGroupConsumer.model.PaymentEvent;
import lombok.experimental.UtilityClass;

@UtilityClass
public class ConsumerValidatorUtil {

    public static boolean isValid(PaymentEvent event) {
        return true;
    }

}
