package dev.mycorrhiza;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Один артефакт, два режима запуска: --spring.profiles.active=proxy или fake.
 * В лаборатории это ДВА процесса с отдельными HTTP-серверами. Поэтому тест отмены
 * действительно проходит по сети, а не вызывает fake-генератор как Java-метод.
 */
@SpringBootApplication
@EnableConfigurationProperties(LabProperties.class)
public class LabApplication {
    public static void main(String[] args) {
        SpringApplication.run(LabApplication.class, args);
    }
}
