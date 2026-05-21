package cn.com.cintel.kafkamonitor.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Data
@Component
@ConfigurationProperties(prefix = "kafka")
public class KafkaClusterConfig {
    
    private List<Cluster> clusters = new ArrayList<>();
    
    @Data
    public static class Cluster {
        private String name;
        private String bootstrapServers;
        private SecurityConfig security = new SecurityConfig();
        
        @Data
        public static class SecurityConfig {
            private String protocol = "PLAINTEXT"; // PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
            private String saslMechanism; // PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI
            private String jaasConfig;
            private String sslTruststoreLocation;
            private String sslTruststorePassword;
            private String sslKeystoreLocation;
            private String sslKeystorePassword;
            private String sslKeyPassword;
        }
    }
}
