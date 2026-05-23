package jpa.basic.kafkaredis.domain.delivery.listener;

import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import jpa.basic.kafkaredis.domain.delivery.service.DeliveryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import static jpa.basic.kafkaredis.common.model.kafka.topic.KafkaTopic.TOPIC_PAYMENT_COMPLETED;

@Slf4j
@Component
@RequiredArgsConstructor
public class DeliveryListener {

    private final DeliveryService deliveryService;

    // 결제 완료 Topic 구독
    // 받아온 데이터는 배송 전용 기능으로 사용
    @KafkaListener(
            topics = TOPIC_PAYMENT_COMPLETED,
            groupId = "delivery-group",
            containerFactory = "deliveryHistoryKafkaListenerContainerFactory"
    )
    public void consume(PaymentCompletedEvent event) {
        log.info("[Delivery Consumer] 결제완료 이벤트 수신 성공");

        // 배송 상태를 PENDING으로 생성 및 저장
        deliveryService.createDeliveryFromPayment(event);
    }
}
