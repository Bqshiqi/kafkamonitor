package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import com.lowagie.text.Document;
import com.lowagie.text.Element;
import com.lowagie.text.Font;
import com.lowagie.text.PageSize;
import com.lowagie.text.Paragraph;
import com.lowagie.text.Phrase;
import com.lowagie.text.pdf.BaseFont;
import com.lowagie.text.pdf.PdfContentByte;
import com.lowagie.text.pdf.PdfPCell;
import com.lowagie.text.pdf.PdfPTable;
import com.lowagie.text.pdf.PdfPageEventHelper;
import com.lowagie.text.pdf.PdfWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.awt.Color;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/**
 * 巡检报告 PDF 渲染（基于 OpenPDF 直接排版）。
 *
 * <p>中文字体解析顺序：
 * <ol>
 *   <li>配置项 {@code inspection.pdf.font-path} 指定的字体文件（支持 .ttf / .ttc，.ttc 默认取第 0 个字体）；</li>
 *   <li>常见系统 CJK 字体（Windows / Linux / macOS）；</li>
 *   <li>内置 CJK 字体 STSong-Light（非嵌入，依赖阅读器字体替换）。</li>
 * </ol>
 */
@Service
public class InspectionPdfService {

    private static final Logger log = LoggerFactory.getLogger(InspectionPdfService.class);

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** 系统常见 CJK 字体候选（按优先级） */
    private static final String[] SYSTEM_FONT_CANDIDATES = {
            // Windows
            "C:/Windows/Fonts/msyh.ttc",
            "C:/Windows/Fonts/msyh.ttf",
            "C:/Windows/Fonts/msyhbd.ttc",
            "C:/Windows/Fonts/simhei.ttf",
            "C:/Windows/Fonts/simsun.ttc",
            "C:/Windows/Fonts/simkai.ttf",
            "C:/Windows/Fonts/Deng.ttf",
            // Linux（Debian/Ubuntu 常见打包位置）
            "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
            "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
            "/usr/share/fonts/truetype/arphic/uming.ttc",
            "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
            "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
            "/usr/share/fonts/opentype/noto/NotoSansCJKsc-Regular.otf",
            "/usr/share/fonts/opentype/noto/NotoSerifCJK-Regular.ttc",
            // 容器镜像 / 其它发行版常见位置
            "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
            "/usr/share/fonts/google-noto-cjk/NotoSansCJK-Regular.ttc",
            "/usr/share/fonts/chinese/TrueType/uming.ttf",
            // macOS
            "/System/Library/Fonts/PingFang.ttc",
            "/System/Library/Fonts/STHeiti Light.ttc",
            "/Library/Fonts/Arial Unicode.ttf"
    };

    private static final Color HEADER_BG = new Color(238, 240, 245);
    private static final Color BORDER = new Color(210, 214, 222);
    private static final Color TEXT_MUTED = new Color(110, 115, 125);

    @Value("${inspection.pdf.font-path:}")
    private String configuredFontPath;

    private volatile BaseFont baseFont;

    /**
     * 渲染巡检报告为 PDF 字节流。
     */
    public byte[] render(InspectionReportResult report) throws Exception {
        BaseFont font = resolveFont();
        Font titleFont = new Font(font, 18, Font.BOLD);
        Font subTitleFont = new Font(font, 10, Font.NORMAL, TEXT_MUTED);
        Font sectionFont = new Font(font, 12.5f, Font.BOLD);
        Font bodyFont = new Font(font, 9.5f, Font.NORMAL);
        Font boldFont = new Font(font, 9.5f, Font.BOLD);
        Font smallFont = new Font(font, 8.5f, Font.NORMAL, TEXT_MUTED);

        Document doc = new Document(PageSize.A4, 40, 40, 48, 46);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PdfWriter writer = PdfWriter.getInstance(doc, out);
        writer.setPageEvent(new FooterEvent(font, "Kafka 集群巡检报告 · " + safe(report.getClusterName())));
        doc.open();

        // 标题
        Paragraph title = new Paragraph("Kafka 集群巡检报告", titleFont);
        title.setAlignment(Element.ALIGN_CENTER);
        title.setSpacingAfter(6f);
        doc.add(title);

        Paragraph subtitle = new Paragraph(
                "集群： " + safe(report.getClusterName())
                        + "    报告编号： " + safe(report.getReportNo())
                        + "    巡检时间： " + (report.getEndTime() != null ? report.getEndTime().format(TIME_FMT) : "-"),
                subTitleFont);
        subtitle.setAlignment(Element.ALIGN_CENTER);
        subtitle.setSpacingAfter(16f);
        doc.add(subtitle);

        // 概览
        doc.add(sectionTitle("一、巡检概览", sectionFont));
        doc.add(buildOverviewTable(report, font, bodyFont, boldFont));

        // 维度得分
        doc.add(sectionTitle("二、维度得分", sectionFont));
        doc.add(buildDimensionTable(report, font, bodyFont, boldFont));

        // 风险与建议
        doc.add(sectionTitle("三、风险与建议", sectionFont));
        // 注意：不能把整节内容包成单个 com.lowagie.text.List 再整体 add，
        // 那样不会跨页分页，超出一页的内容会被静默裁掉（表现为 PDF 只有 1 页、后续章节为空）。
        // 改为逐个元素添加，交由 Document 正常分页。
        for (Element e : buildRiskSection(report, bodyFont, smallFont)) {
            doc.add(e);
        }

        // 巡检明细
        doc.add(sectionTitle("四、巡检明细", sectionFont));
        for (Element e : buildDetailSection(report, font, bodyFont, boldFont, smallFont)) {
            doc.add(e);
        }

        doc.close();
        return out.toByteArray();
    }

    // ==================== 表格构建 ====================

    private PdfPTable buildOverviewTable(InspectionReportResult r, BaseFont font, Font bodyFont, Font boldFont) throws Exception {
        PdfPTable table = new PdfPTable(new float[]{1.2f, 1f, 1.2f, 1f});
        table.setWidthPercentage(100);
        table.setSpacingAfter(14f);

        table.addCell(labelCell("健康总分", font));
        table.addCell(valueCell(r.getScore() + " 分", font, boldFont));
        table.addCell(labelCell("健康评级", font));
        table.addCell(valueCell(safe(r.getGradeName()), font, boldFont));

        table.addCell(labelCell("通过项", font));
        table.addCell(valueCell(String.valueOf(r.getPassedCount()), font, bodyFont));
        table.addCell(labelCell("警告项", font));
        table.addCell(valueCell(String.valueOf(r.getWarnCount()), font, bodyFont));

        table.addCell(labelCell("失败项", font));
        table.addCell(valueCell(String.valueOf(r.getFailedCount()), font, bodyFont));
        table.addCell(labelCell("采集失败项", font));
        table.addCell(valueCell(String.valueOf(r.getCollectFailedCount()) + "（不计入总分）", font, bodyFont));

        table.addCell(labelCell("巡检项总数", font));
        table.addCell(valueCell(String.valueOf(r.getTotalItems()), font, bodyFont));
        table.addCell(labelCell("耗时", font));
        table.addCell(valueCell(r.getDurationMs() + " ms", font, bodyFont));

        if (r.isCapped()) {
            PdfPCell note = new PdfPCell(new Phrase("提示：本次巡检存在「严重」级失败项，健康总分已按规则封顶。", new Font(font, 9f, Font.BOLD, new Color(200, 40, 40))));
            note.setColspan(4);
            note.setPadding(7f);
            note.setBackgroundColor(new Color(255, 244, 244));
            note.setBorderColor(BORDER);
            table.addCell(note);
        }
        return table;
    }

    private PdfPTable buildDimensionTable(InspectionReportResult r, BaseFont font, Font bodyFont, Font boldFont) throws Exception {
        PdfPTable table = new PdfPTable(new float[]{2f, 1f, 1f, 1f, 1f, 1f});
        table.setWidthPercentage(100);
        table.setSpacingAfter(14f);

        String[] headers = {"维度", "权重", "得分", "通过", "警告", "失败"};
        for (String h : headers) {
            PdfPCell c = new PdfPCell(new Phrase(h, boldFont));
            c.setPadding(6f);
            c.setBackgroundColor(HEADER_BG);
            c.setBorderColor(BORDER);
            c.setHorizontalAlignment(Element.ALIGN_CENTER);
            table.addCell(c);
        }
        if (r.getDimensions() != null) {
            for (InspectionDimensionResult d : r.getDimensions()) {
                table.addCell(bodyCell(safe(d.getName()), bodyFont, Element.ALIGN_LEFT));
                table.addCell(bodyCell(d.getWeight() + "%", bodyFont, Element.ALIGN_CENTER));
                table.addCell(bodyCell(d.getScore() + " 分", boldFont, Element.ALIGN_CENTER));
                table.addCell(bodyCell(String.valueOf(d.getPassedCount()), bodyFont, Element.ALIGN_CENTER));
                table.addCell(bodyCell(String.valueOf(d.getWarnCount()), bodyFont, Element.ALIGN_CENTER));
                table.addCell(bodyCell(String.valueOf(d.getFailedCount()), bodyFont, Element.ALIGN_CENTER));
            }
        }
        return table;
    }

    private List<Element> buildRiskSection(InspectionReportResult r, Font bodyFont, Font smallFont) {
        List<Element> elements = new ArrayList<>();
        if (r.getDimensions() != null) {
            for (InspectionDimensionResult d : r.getDimensions()) {
                if (d.getItems() == null) continue;
                for (InspectionItemResult i : d.getItems()) {
                    if (!"FAIL".equals(i.getStatus()) && !"WARN".equals(i.getStatus())) continue;
                    StringBuilder sb = new StringBuilder();
                    sb.append("[").append("FAIL".equals(i.getStatus()) ? "失败" : "警告").append("] ")
                            .append("[").append(safe(i.getSeverity())).append("] ")
                            .append(safe(i.getItemName()));
                    if (i.getMessage() != null && !i.getMessage().isBlank()) {
                        sb.append(" —— ").append(i.getMessage());
                    }
                    if (i.getSuggestion() != null && !"-".equals(i.getSuggestion()) && !i.getSuggestion().isBlank()) {
                        sb.append("（建议：").append(i.getSuggestion()).append("）");
                    }
                    Paragraph p = new Paragraph(sb.toString(), bodyFont);
                    p.setSpacingAfter(4f);
                    elements.add(p);
                }
            }
        }
        if (elements.isEmpty()) {
            Paragraph ok = new Paragraph("未发现风险项，集群状态良好。", bodyFont);
            ok.setSpacingAfter(14f);
            elements.add(ok);
        }
        return elements;
    }

    private List<Element> buildDetailSection(InspectionReportResult r, BaseFont font, Font bodyFont, Font boldFont, Font smallFont) throws Exception {
        List<Element> elements = new ArrayList<>();
        if (r.getDimensions() == null || r.getDimensions().isEmpty()) {
            elements.add(new Paragraph("无明细数据。", bodyFont));
            return elements;
        }
        for (InspectionDimensionResult d : r.getDimensions()) {
            Paragraph h = new Paragraph(safe(d.getName()) + "（权重 " + d.getWeight() + "% · " + d.getScore() + " 分）", boldFont);
            h.setSpacingBefore(10f);
            h.setSpacingAfter(4f);
            elements.add(h);

            PdfPTable table = new PdfPTable(new float[]{0.9f, 2.2f, 2.1f, 0.9f, 4.2f});
            table.setWidthPercentage(100);
            table.setSpacingAfter(10f);
            table.setSplitLate(false); // 允许跨页拆分，避免整表溢出被裁掉
            String[] headers = {"状态", "巡检项", "实测值", "级别", "结论与建议"};
            for (String hd : headers) {
                PdfPCell c = new PdfPCell(new Phrase(hd, boldFont));
                c.setPadding(5f);
                c.setBackgroundColor(HEADER_BG);
                c.setBorderColor(BORDER);
                c.setHorizontalAlignment(Element.ALIGN_CENTER);
                table.addCell(c);
            }
            if (d.getItems() != null) {
                for (InspectionItemResult i : d.getItems()) {
                    table.addCell(bodyCell(statusText(i.getStatus()), bodyFont, Element.ALIGN_CENTER));
                    table.addCell(bodyCell(safe(i.getItemName()), bodyFont, Element.ALIGN_LEFT));
                    table.addCell(bodyCell(i.getMetricValue() == null ? "-" : i.getMetricValue(), bodyFont, Element.ALIGN_LEFT));
                    table.addCell(bodyCell(safe(i.getSeverity()), bodyFont, Element.ALIGN_CENTER));
                    StringBuilder sb = new StringBuilder(i.getMessage() == null ? "-" : i.getMessage());
                    if (i.getSuggestion() != null && !"-".equals(i.getSuggestion()) && !i.getSuggestion().isBlank()) {
                        sb.append("\n建议：").append(i.getSuggestion());
                    }
                    table.addCell(bodyCell(sb.toString(), smallFont, Element.ALIGN_LEFT));
                }
            }
            table.setHeaderRows(1); // 表格跨页时重复表头
            elements.add(table);
        }
        return elements;
    }

    // ==================== 单元格工具 ====================

    private PdfPCell labelCell(String text, BaseFont font) {
        PdfPCell c = new PdfPCell(new Phrase(text, new Font(font, 9.5f, Font.BOLD)));
        c.setPadding(7f);
        c.setBackgroundColor(HEADER_BG);
        c.setBorderColor(BORDER);
        c.setVerticalAlignment(Element.ALIGN_MIDDLE);
        return c;
    }

    private PdfPCell valueCell(String text, BaseFont font, Font valueFont) {
        PdfPCell c = new PdfPCell(new Phrase(text, valueFont));
        c.setPadding(7f);
        c.setBorderColor(BORDER);
        c.setVerticalAlignment(Element.ALIGN_MIDDLE);
        return c;
    }

    private PdfPCell bodyCell(String text, Font font, int align) {
        PdfPCell c = new PdfPCell(new Phrase(text, font));
        c.setPadding(5f);
        c.setBorderColor(BORDER);
        c.setHorizontalAlignment(align);
        c.setVerticalAlignment(Element.ALIGN_MIDDLE);
        return c;
    }

    private Paragraph sectionTitle(String text, Font font) {
        Paragraph p = new Paragraph(text, font);
        p.setSpacingBefore(6f);
        p.setSpacingAfter(8f);
        return p;
    }

    private static String statusText(String status) {
        if (status == null) return "-";
        switch (status) {
            case "PASS": return "通过";
            case "WARN": return "警告";
            case "FAIL": return "失败";
            default: return "采集失败";
        }
    }

    private static String safe(String s) {
        return s == null ? "-" : s;
    }

    // ==================== 字体解析 ====================

    private BaseFont resolveFont() {
        BaseFont cached = baseFont;
        if (cached != null) return cached;
        synchronized (this) {
            if (baseFont != null) return baseFont;
            BaseFont f = null;
            if (configuredFontPath != null && !configuredFontPath.isBlank()) {
                f = loadFontFile(configuredFontPath.trim());
                if (f != null) {
                    log.info("巡检报告 PDF 使用配置字体: {}", configuredFontPath);
                } else {
                    log.warn("配置字体不可用，尝试系统字体: {}", configuredFontPath);
                }
            }
            if (f == null) {
                for (String path : SYSTEM_FONT_CANDIDATES) {
                    f = loadFontFile(path);
                    if (f != null) {
                        log.info("巡检报告 PDF 使用系统字体: {}", path);
                        break;
                    }
                }
            }
            if (f == null) {
                f = loadCjkNamedFont();
            }
            baseFont = f;
            return baseFont;
        }
    }

    private BaseFont loadFontFile(String path) {
        try {
            if (!new File(path).exists()) return null;
            String fontPath = path;
            if (path.toLowerCase().endsWith(".ttc")) {
                fontPath = path + ",0";
            }
            return BaseFont.createFont(fontPath, BaseFont.IDENTITY_H, BaseFont.EMBEDDED);
        } catch (Exception e) {
            log.debug("加载字体失败 {}: {}", path, e.getMessage());
            return null;
        }
    }

    private BaseFont loadCjkNamedFont() {
        try {
            log.warn("未找到可嵌入的中文字体，回退使用内置 CJK 字体 STSong-Light（非嵌入），如显示异常请配置 inspection.pdf.font-path");
            return BaseFont.createFont("STSong-Light", "UniGB-UCS2-H", BaseFont.NOT_EMBEDDED);
        } catch (Exception e) {
            log.error("加载内置 CJK 字体失败", e);
            try {
                return BaseFont.createFont(BaseFont.HELVETICA, BaseFont.WINANSI, BaseFont.NOT_EMBEDDED);
            } catch (Exception ex) {
                throw new IllegalStateException("无法初始化 PDF 字体", ex);
            }
        }
    }

    /** 页脚：左侧说明 + 右侧页码 */
    private static class FooterEvent extends PdfPageEventHelper {
        private final BaseFont font;
        private final String left;

        FooterEvent(BaseFont font, String left) {
            this.font = font;
            this.left = left;
        }

        @Override
        public void onEndPage(PdfWriter writer, Document document) {
            PdfContentByte cb = writer.getDirectContent();
            cb.saveState();
            cb.setColorFill(TEXT_MUTED);
            cb.setFontAndSize(font, 8);
            float y = document.bottom() - 16;
            cb.beginText();
            cb.setTextMatrix(document.left(), y);
            cb.showText(left);
            String page = "第 " + writer.getPageNumber() + " 页";
            float w = font.getWidthPoint(page, 8);
            cb.setTextMatrix(document.right() - w, y);
            cb.showText(page);
            cb.endText();
            cb.restoreState();
        }
    }
}
