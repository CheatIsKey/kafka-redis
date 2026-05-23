package jpa.basic.kafkaredis.domain.payment.service;

import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import jpa.basic.kafkaredis.domain.payment.model.request.CompletePaymentRequest;
import jpa.basic.kafkaredis.domain.payment.produce.PaymentProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Service
@RequiredArgsConstructor
public class PaymentService {

    private final PaymentProducer producer;

    public void paymentComplete(CompletePaymentRequest request) {

        // 결제 PG 사 통신 로직
        // 실제 결제 시도 로직 들어가는 자리

        // 결제 시도 로직

        // 결제가 최종적으로 성공했으면 해당 메시지 발행

        // 실제로 결제가 성공한 시간
        // 파싱 에러를 막기 위한 포멧팅
        String paidAt = LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);

        PaymentCompletedEvent event = PaymentCompletedEvent.builder()
                .paymentId(request.getPaymentId())
                .orderId(request.getOrderId())
                .productId(request.getProductId())
                .userId(request.getUserId())
                .category(request.getCategory())
                .quantity(request.getQuantity())
                .paidAt(paidAt)
                .build();


        producer.send(event);
    }
}
