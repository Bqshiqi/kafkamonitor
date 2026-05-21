package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BrokerInfo {
    private Integer id;
    private String host;
    private Integer port;
    private String rack;
    /** 节点状态: online / offline */
    private String status;
    /** 是否为集群控制器(Controller) */
    private boolean controller;
}
