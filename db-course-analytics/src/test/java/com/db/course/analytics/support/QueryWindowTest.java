package com.db.course.analytics.support;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link QueryWindow} 的默认值语义。
 *
 * <p>默认值看着琐碎，但它是"两个页面数字对不上"的常见根因：缺省基准日错一天，
 * 或者缺省跨度在一个接口里是 7 天、另一个是 30 天，都不会报错。所以把
 * "基准日是昨天""缺省 30 天"这两条钉成测试。
 */
class QueryWindowTest {

    @Test
    @DisplayName("不传参数时：结束于昨天（UTC），缺省跨度 30 天含首尾")
    void defaultsToYesterdayUtc() {
        QueryWindow w = QueryWindow.of(null, null);
        LocalDate yesterday = LocalDate.now(ZoneOffset.UTC).minusDays(1);

        assertEquals(yesterday, w.to(), "基准日必须是昨天 —— T+1 链路里今天的数据还没算完");
        assertEquals(yesterday.minusDays(29), w.from());
        assertEquals(30, w.days());
    }

    @Test
    @DisplayName("只给 to 时，from 由 to 往回推，而不是由今天往回推")
    void fromIsRelativeToGivenTo() {
        QueryWindow w = QueryWindow.of(null, "2026-03-31");
        assertEquals(LocalDate.parse("2026-03-31"), w.to());
        assertEquals(LocalDate.parse("2026-03-02"), w.from());
    }

    @Test
    @DisplayName("跨度可以自定义（留存页要 90 天）")
    void honoursCustomSpan() {
        QueryWindow w = QueryWindow.of(null, "2026-03-31", 90);
        assertEquals(90, w.days());
    }

    @Test
    @DisplayName("给定可用数据范围时：from/to 都不传就用整段范围")
    void defaultsToAvailableRangeWhenBothBlank() {
        LocalDate availableFrom = LocalDate.parse("2025-11-26");
        LocalDate availableTo = LocalDate.parse("2026-11-25");

        QueryWindow w = QueryWindow.of(null, null, QueryWindow.DEFAULT_DAYS, availableFrom, availableTo);

        assertEquals(availableFrom, w.from(), "分块回填按历史顺序补数，默认窗口必须覆盖最早一天");
        assertEquals(availableTo, w.to(), "最新一天就是数据的终点");
        assertEquals(365, w.days());
    }

    @Test
    @DisplayName("显式传 to 时仍按 to 往回推，不扩展到全部可用范围")
    void explicitToStillUsesRelativeSpan() {
        QueryWindow w = QueryWindow.of(null, "2026-03-31", QueryWindow.DEFAULT_DAYS,
                LocalDate.parse("2025-11-26"), LocalDate.parse("2026-11-25"));

        assertEquals(LocalDate.parse("2026-03-31"), w.to());
        assertEquals(LocalDate.parse("2026-03-02"), w.from());
    }

    @Test
    @DisplayName("from 晚于 to 时报错，而不是安静地返回空结果")
    void rejectsInvertedRange() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> QueryWindow.of("2026-05-01", "2026-04-01"));
        assertTrue(e.getMessage().contains("不能晚于"), e.getMessage());
    }

    @Test
    @DisplayName("日期格式错误时，消息里带上参数名和原值")
    void reportsWhichParameterIsBad() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> QueryWindow.of("2026/04/01", null));
        assertTrue(e.getMessage().contains("from"), e.getMessage());
        assertTrue(e.getMessage().contains("2026/04/01"), e.getMessage());
    }

    @Test
    @DisplayName("跨度超上限被拒（拦住 from=1900-01-01 这类试探）")
    void rejectsAbsurdSpan() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> QueryWindow.of("1900-01-01", "2026-12-31"));
        assertTrue(e.getMessage().contains("上限"), e.getMessage());
    }

    @Test
    @DisplayName("单日窗口是合法的（跨度 1 天）")
    void allowsSingleDay() {
        QueryWindow w = QueryWindow.of("2026-11-25", "2026-11-25");
        assertEquals(1, w.days());
        assertEquals("2026-11-25..2026-11-25", w.key());
    }
}
