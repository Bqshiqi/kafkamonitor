package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TaskInfo {
    private int id;
    private String state;       // RUNNING / FAILED / UNASSIGNED
    private String workerId;
    private String trace;       // error trace if FAILED
}
