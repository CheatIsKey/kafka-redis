package jpa.basic.kafkaredis.common.config.kafka.produce;

import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@EnableKafka
@Configuration
public class KafkaProduceConfig {

    // 스프링 부트에 Kafka 클러스터 주소 연결
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /**
     * ProduceFactory 설계
     * 스프링 부트에서 발생한 이벤트를 Kafka에 저장시키는 역할을 수행
     */
    @Bean
    public ProducerFactory<String, PaymentCompletedEvent> eventProducerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }

    /**
     * kafkaTemplate 설계
     * 스프링 부트와 Kafka가 소통할 때 사용하는 객체
     */
    @Bean
    public KafkaTemplate<String, PaymentCompletedEvent> eventKafkaTemplate() {
        return new KafkaTemplate<>(eventProducerFactory());
    }
}
