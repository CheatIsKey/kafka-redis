package jpa.basic.kafkaredis.domain.productRanking.listener;

import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import jpa.basic.kafkaredis.domain.productRanking.service.ProductRankingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.LocalDateTime;

import static jpa.basic.kafkaredis.common.model.kafka.topic.KafkaTopic.TOPIC_PAYMENT_COMPLETED;

@Component
@Slf4j
@RequiredArgsConstructor
public class ProductListener {

    private final ProductRankingService productRankingService;

    // 등록한 ConsumerFactory, ListenerContainerFactory를 통해서 Kafka에서 데이터를 가져오기
    @KafkaListener(
            topics = TOPIC_PAYMENT_COMPLETED,
            groupId = "product-ranking-group",
            containerFactory = "productRankingKafkaListenerContainerFactory"
    )
    public void consume(PaymentCompletedEvent event) {
        log.info("성공적으로 값을 가져왔습니다 (상품 랭킹 조회 리스너)");

        // 결제 완료된 시간을 기준으로 판매 완료 랭킹을 반영
        // 결제 완료된 시간 형변환 String -> LocalDateTime -> LocalDate
        LocalDateTime paidAt = LocalDateTime.parse(event.getPaidAt());
        LocalDate currentDate = paidAt.toLocalDate();

        productRankingService.increaseProductRanking(event.getProductId(), currentDate);
    }
}
