package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class TextScanTest {

    @Test
    void indexOfIgnoreCaseFindsMixedCaseAndHonoursTheStartOffset() {
        assertThat(TextScan.indexOfIgnoreCase("<META Charset=x>", "charset", 0)).isEqualTo(6);
        assertThat(TextScan.indexOfIgnoreCase("charset charset", "CHARSET", 1)).isEqualTo(8);
        assertThat(TextScan.indexOfIgnoreCase("abc", "abcd", 0)).isEqualTo(-1);
        assertThat(TextScan.indexOfIgnoreCase("abc", "", 2)).isEqualTo(2);
        assertThat(TextScan.indexOfIgnoreCase("abc", "b", -5)).isEqualTo(1);
    }

    @Test
    void indexOfIgnoreCaseFoldsAsciiOnly() {
        assertThat(TextScan.indexOfIgnoreCase("\u0130", "i", 0)).isEqualTo(-1);
        assertThat(TextScan.indexOfIgnoreCase("\uD83D\uDE00x", "x", 0)).isEqualTo(2);
    }

    @Test
    void containsWordNeedsNonWordNeighbours() {
        assertThat(TextScan.containsWord("the $select option", "select")).isTrue();
        assertThat(TextScan.containsWord("select", "select")).isTrue();
        assertThat(TextScan.containsWord("preselect", "select")).isFalse();
        assertThat(TextScan.containsWord("select_all", "select")).isFalse();
        assertThat(TextScan.containsWord("selected select", "select")).isTrue();
        assertThat(TextScan.containsWord("anything", "")).isFalse();
    }

    @Test
    void splitLiteralKeepsEmptyPartsAndSplitsOnTheWholeSeparator() {
        assertThat(TextScan.splitLiteral("a\r\nb\r\n\r\nc\r\n", "\r\n"))
                .containsExactly("a", "b", "", "c", "");
        assertThat(TextScan.splitLiteral("a\nb", "\r\n")).containsExactly("a\nb");
        assertThat(TextScan.splitLiteral("", "||")).isEqualTo(List.of(""));
        assertThat(TextScan.splitLiteral("a.b", ".")).containsExactly("a", "b");
        assertThatThrownBy(() -> TextScan.splitLiteral("a", ""))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void runLengthStopsAtTheFirstRejectedChar() {
        assertThat(TextScan.runLength("abc-12 x", 0, c -> c != ' ')).isEqualTo(6);
        assertThat(TextScan.runLength("abc", 3, c -> true)).isZero();
        assertThat(TextScan.runLength("abc", 1, c -> c == 'a')).isZero();
    }
}
