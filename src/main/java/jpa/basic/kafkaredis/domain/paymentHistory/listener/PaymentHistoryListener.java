package jpa.basic.kafkaredis.domain.paymentHistory.listener;

import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import jpa.basic.kafkaredis.domain.paymentHistory.service.PaymentHistoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import static jpa.basic.kafkaredis.common.model.kafka.topic.KafkaTopic.TOPIC_PAYMENT_COMPLETED;

@Component
@Slf4j
@RequiredArgsConstructor
public class PaymentHistoryListener {

    private final PaymentHistoryService  paymentHistoryService;

    // payment-completed Topic을 구독하는 Listener 생성
    @KafkaListener(
            topics = TOPIC_PAYMENT_COMPLETED,
            groupId = "payment-history-group",
            containerFactory = "paymentHistoryKafkaListenerContainerFactory"
    )
    public void consume(PaymentCompletedEvent event) {
        log.info("[Consumer History] 결제 완료 이벤트 수신");

        paymentHistoryService.savePaymentHistory(event);
    }
}
