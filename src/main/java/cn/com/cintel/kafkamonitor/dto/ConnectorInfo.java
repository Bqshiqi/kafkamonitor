package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ConnectorInfo {
    private String name;
    private String type;            // source / sink
    private String state;           // RUNNING / PAUSED / FAILED / UNASSIGNED
    private String workerId;
    private Map<String, String> config;
    private List<TaskInfo> tasks;
    private String trace;           // error trace if FAILED
}
