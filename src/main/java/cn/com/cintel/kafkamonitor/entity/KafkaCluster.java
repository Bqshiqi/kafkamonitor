package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "kafka_cluster")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class KafkaCluster {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @Column(name = "cluster_name", nullable = false, unique = true, length = 100)
    private String clusterName;
    
    @Column(name = "bootstrap_servers", nullable = false, length = 500)
    private String bootstrapServers;
    
    @Column(name = "security_protocol", length = 50)
    private String securityProtocol = "PLAINTEXT";
    
    @Column(name = "sasl_mechanism", length = 50)
    private String saslMechanism;
    
    @Column(name = "sasl_jaas_config", columnDefinition = "TEXT")
    private String saslJaasConfig;
    
    @Column(name = "ssl_truststore_location", length = 500)
    private String sslTruststoreLocation;
    
    @Column(name = "ssl_truststore_password", length = 500)
    private String sslTruststorePassword;
    
    @Column(name = "ssl_keystore_location", length = 500)
    private String sslKeystoreLocation;
    
    @Column(name = "ssl_keystore_password", length = 500)
    private String sslKeystorePassword;
    
    @Column(name = "ssl_key_password", length = 500)
    private String sslKeyPassword;
    
    @Column(name = "enabled")
    @Builder.Default
    private Boolean enabled = true;
    
    @Column(name = "connect_url", length = 500)
    private String connectUrl;
    
    @Column(name = "remark", length = 500)
    private String remark;
    
    @Column(name = "create_time")
    private LocalDateTime createTime;
    
    @Column(name = "update_time")
    private LocalDateTime updateTime;
    
    @PrePersist
    protected void onCreate() {
        createTime = LocalDateTime.now();
        updateTime = LocalDateTime.now();
    }
    
    @PreUpdate
    protected void onUpdate() {
        updateTime = LocalDateTime.now();
    }
}
