package jpa.basic.kafkaredis.common.config.kafka.consumer;

import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    // Kafka 주소
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private Map<String, Object> baseConsumerProps(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        return props;
    }

    private ConsumerFactory<String, PaymentCompletedEvent> buildConsumerFactory(String groupId) {
        JsonDeserializer<PaymentCompletedEvent> deserializer
                = new JsonDeserializer<>(PaymentCompletedEvent.class);

        return new DefaultKafkaConsumerFactory<>(
                baseConsumerProps(groupId),
                new StringDeserializer(),
                deserializer
        );
    }

    // Error Handler 생성
    // DLT 활용
    @Bean
    public CommonErrorHandler commonErrorHandlerWithDLT(
            KafkaTemplate<String, PaymentCompletedEvent> paymentCompletedEventKafkaTemplate
    ) {
        // 재시도가 끝까지 실패한 경우 DLT Topic으로 해당 메시지 전송
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(paymentCompletedEventKafkaTemplate);

        // 1초 간격으로 재시도 2회 수행 (최초 1회 + 2회 = 총 3회)
        FixedBackOff backOff = new FixedBackOff(1_000L, 2L);

        return new DefaultErrorHandler(recoverer, backOff);
    }

    // ConsumerFactory 생성
    // Consume 정보를 기준으로 오늘 가장 많이 판매된 상품의 랭킹을 구하는 작업
    @Bean
    public ConsumerFactory<String, PaymentCompletedEvent> productRankingConsumerFactory() {
        return buildConsumerFactory("product-ranking-group");
    }

    // ListenerContainer -> Kafka Topic에 값이 들어왔는지 감지하는 리스너
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> productRankingKafkaListenerContainerFactory(
            CommonErrorHandler commonErrorHandlerWithDLT
    ) {
        ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(productRankingConsumerFactory());
        factory.setCommonErrorHandler(commonErrorHandlerWithDLT);
        return factory;
    }

    // 결제 기록 전용 Consumer Group 생성
    @Bean
    public ConsumerFactory<String, PaymentCompletedEvent> paymentHistoryConsumerFactory() {
        return buildConsumerFactory("payment-history-group");
    }

    // 결제 기록 전용 Consumer Factory가 동작할 수 있게 하는 Listener
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> paymentHistoryKafkaListenerContainerFactory(
            CommonErrorHandler commonErrorHandlerWithDLT
    ) {
        ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(paymentHistoryConsumerFactory());
        factory.setCommonErrorHandler(commonErrorHandlerWithDLT);
        return factory;
    }

    // 배송 전용 Consumer Group 생성
    @Bean
    public ConsumerFactory<String, PaymentCompletedEvent> deliveryConsumerFactory() {
        return buildConsumerFactory("delivery-group");
    }

    // 배송 전용 Listener
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> deliveryHistoryKafkaListenerContainerFactory(
            CommonErrorHandler commonErrorHandlerWithDLT
    ) {
        ConcurrentKafkaListenerContainerFactory<String, PaymentCompletedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(deliveryConsumerFactory());
        factory.setCommonErrorHandler(commonErrorHandlerWithDLT);
        return factory;
    }
}
