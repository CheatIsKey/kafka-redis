package jpa.basic.kafkaredis.domain.payment.produce;

import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import static jpa.basic.kafkaredis.common.model.kafka.topic.KafkaTopic.TOPIC_PAYMENT_COMPLETED;

@Service
@RequiredArgsConstructor
public class PaymentProducer {

    // Kafka에 메시지를 보내는 역할
    // 스프링 부트와 Kafka가 소통할 떄 필요한 KafkaTemplate 선언
    private final KafkaTemplate<String, PaymentCompletedEvent> paymentCompletedEventKafkaTemplate;

    public void send(PaymentCompletedEvent event) {
        // 어떤 Topic으로, 어떤 값을 보낼지 지정
        paymentCompletedEventKafkaTemplate.send(TOPIC_PAYMENT_COMPLETED, event);
    }
}
