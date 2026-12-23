package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import cn.com.cintel.kafkamonitor.entity.InspectionItemConfig;
import cn.com.cintel.kafkamonitor.entity.InspectionSetting;
import cn.com.cintel.kafkamonitor.repository.InspectionItemConfigRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionSettingRepository;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.DefaultItem;
import com.google.gson.Gson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 巡检配置服务：巡检项阈值配置 + 定时巡检设置。
 *
 * <p>巡检项目录以内置定义为基准（编码/名称/维度/单位/默认阈值），数据库
 * {@code inspection_item_config} 中的记录作为覆盖项；即使库中无记录也能正常巡检。
 * 权重为系统固定值，接口不接受修改。
 */
@Service
public class InspectionConfigService {

    private static final Logger log = LoggerFactory.getLogger(InspectionConfigService.class);

    public static final String KEY_SCHEDULE_ENABLED = "schedule.enabled";
    public static final String KEY_SCHEDULE_CRON = "schedule.cron";
    public static final String DEFAULT_CRON = "0 0 8 * * ?";

    private final InspectionItemConfigRepository configRepository;
    private final InspectionSettingRepository settingRepository;
    private final Gson gson = new Gson();

    public InspectionConfigService(InspectionItemConfigRepository configRepository,
                                   InspectionSettingRepository settingRepository) {
        this.configRepository = configRepository;
        this.settingRepository = settingRepository;
    }

    // ==================================================================
    // 巡检项配置
    // ==================================================================

    /** 全部巡检项配置（库中覆盖项 + 内置默认），按目录顺序 */
    public List<InspectionItemConfigView> listConfigs() {
        Map<String, InspectionItemConfig> db = new LinkedHashMap<>();
        try {
            for (InspectionItemConfig e : configRepository.findAll()) {
                if (e.getItemCode() != null) db.put(e.getItemCode(), e);
            }
        } catch (Exception e) {
            log.warn("读取巡检项配置失败，使用内置默认: {}", e.getMessage());
        }
        List<InspectionItemConfigView> out = new ArrayList<>();
        for (DefaultItem d : InspectionCatalog.defaults()) {
            out.add(toView(d, db.get(d.code())));
        }
        return out;
    }

    /** 供巡检执行使用的配置表（itemCode -> 配置） */
    public Map<String, InspectionItemConfigView> loadConfigs() {
        return listConfigs().stream()
                .collect(Collectors.toMap(InspectionItemConfigView::getItemCode, v -> v, (a, b) -> a, LinkedHashMap::new));
    }

    /** 批量更新巡检项配置（仅阈值/启用/严重级别/建议可改，权重固定） */
    @Transactional
    public int updateConfigs(List<InspectionItemConfigView> updates, String updatedBy) {
        if (updates == null || updates.isEmpty()) return 0;
        int count = 0;
        for (InspectionItemConfigView u : updates) {
            if (u == null || u.getItemCode() == null) continue;
            DefaultItem def = InspectionCatalog.defaultOf(u.getItemCode());
            if (def == null) continue; // 仅允许配置已知巡检项
            try {
                InspectionItemConfig entity = configRepository.findByItemCode(def.code())
                        .orElseGet(() -> InspectionItemConfig.builder()
                                .itemCode(def.code())
                                .itemName(def.name())
                                .category(def.category())
                                .categoryName(def.categoryName())
                                .weight(BigDecimal.ONE)
                                .build());
                if (u.getEnabled() != null) {
                    entity.setEnabled(u.getEnabled());
                }
                if (u.getSeverity() != null && !u.getSeverity().isBlank()) {
                    entity.setSeverity(u.getSeverity().trim());
                }
                if (u.getSuggestion() != null) {
                    entity.setSuggestion(truncate(u.getSuggestion().trim(), 500));
                }
                if (u.getThreshold() != null) {
                    String json = toJson(u.getThreshold());
                    if (json != null) entity.setThresholdConfig(json);
                }
                entity.setUpdatedBy(updatedBy);
                entity.setUpdatedAt(LocalDateTime.now());
                configRepository.save(entity);
                count++;
            } catch (Exception e) {
                log.warn("更新巡检项配置失败 {}: {}", def.code(), e.getMessage());
            }
        }
        return count;
    }

    private InspectionItemConfigView toView(DefaultItem d, InspectionItemConfig e) {
        boolean enabled = true;
        String severity = d.severity();
        String suggestion = d.suggestion();
        String json = null;
        Long id = null;
        BigDecimal weight = BigDecimal.ONE;
        String updatedBy = null;
        LocalDateTime updatedAt = null;

        if (e != null) {
            id = e.getId();
            enabled = e.getEnabled() == null || e.getEnabled();
            if (e.getSeverity() != null && !e.getSeverity().isBlank()) severity = e.getSeverity();
            if (e.getSuggestion() != null) suggestion = e.getSuggestion();
            if (e.getWeight() != null) weight = e.getWeight();
            json = e.getThresholdConfig();
            updatedBy = e.getUpdatedBy();
            updatedAt = e.getUpdatedAt();
        }
        InspectionThreshold threshold = (json == null || json.isBlank())
                ? d.threshold() : parseThreshold(json, d.code());
        return InspectionItemConfigView.builder()
                .id(id)
                .itemCode(d.code())
                .itemName(d.name())
                .category(d.category())
                .categoryName(d.categoryName())
                .enabled(enabled)
                .severity(severity)
                .weight(weight)
                .threshold(threshold)
                .thresholdText(InspectionCatalog.describe(threshold, d.unit()))
                .unit(d.unit())
                .suggestion(suggestion)
                .updatedBy(updatedBy)
                .updatedAt(updatedAt)
                .build();
    }

    /** 解析阈值 JSON，失败时回退为「系统判定」以避免误判 */
    public InspectionThreshold parseThreshold(String json, String itemCode) {
        try {
            InspectionThreshold t = gson.fromJson(json, InspectionThreshold.class);
            if (t == null) return InspectionThreshold.none();
            String dir = t.getDir();
            if (!InspectionThreshold.DIR_UPPER.equals(dir)
                    && !InspectionThreshold.DIR_LOWER.equals(dir)
                    && !InspectionThreshold.DIR_NONE.equals(dir)) {
                t.setDir(InspectionThreshold.DIR_UPPER);
            }
            return t;
        } catch (Exception e) {
            log.warn("巡检项 {} 阈值配置解析失败，回退为系统判定: {}", itemCode, e.getMessage());
            return InspectionThreshold.none();
        }
    }

    /** 序列化阈值；失败返回 null（调用方跳过更新） */
    public String toJson(InspectionThreshold threshold) {
        try {
            return gson.toJson(threshold);
        } catch (Exception e) {
            log.warn("阈值配置序列化失败: {}", e.getMessage());
            return null;
        }
    }

    public String unitOf(String itemCode) {
        DefaultItem d = InspectionCatalog.defaultOf(itemCode);
        return d == null ? "" : d.unit();
    }

    // ==================================================================
    // 定时巡检设置
    // ==================================================================

    public boolean isScheduleEnabled() {
        try {
            return settingRepository.findById(KEY_SCHEDULE_ENABLED)
                    .map(s -> "true".equalsIgnoreCase(s.getSettingValue()))
                    .orElse(false);
        } catch (Exception e) {
            log.warn("读取定时巡检开关失败: {}", e.getMessage());
            return false;
        }
    }

    public String getScheduleCron() {
        try {
            return settingRepository.findById(KEY_SCHEDULE_CRON)
                    .map(InspectionSetting::getSettingValue)
                    .filter(v -> v != null && !v.isBlank())
                    .orElse(DEFAULT_CRON);
        } catch (Exception e) {
            log.warn("读取定时巡检 cron 失败: {}", e.getMessage());
            return DEFAULT_CRON;
        }
    }

    @Transactional
    public void updateSchedule(Boolean enabled, String cron, String updatedBy) {
        if (enabled != null) {
            saveSetting(KEY_SCHEDULE_ENABLED, String.valueOf(enabled), updatedBy);
        }
        if (cron != null && !cron.isBlank()) {
            saveSetting(KEY_SCHEDULE_CRON, cron.trim(), updatedBy);
        }
    }

    private void saveSetting(String key, String value, String updatedBy) {
        InspectionSetting setting = settingRepository.findById(key)
                .orElseGet(() -> InspectionSetting.builder().settingKey(key).build());
        setting.setSettingValue(value);
        setting.setUpdatedBy(updatedBy);
        setting.setUpdatedAt(LocalDateTime.now());
        settingRepository.save(setting);
    }

    /** 校验 cron 表达式（Spring 6 位格式：秒 分 时 日 月 周） */
    public static boolean isValidCron(String cron) {
        return cron != null && !cron.isBlank() && CronExpression.isValidExpression(cron.trim());
    }

    private static String truncate(String s, int max) {
        if (s == null) return null;
        return s.length() <= max ? s : s.substring(0, max);
    }
}
