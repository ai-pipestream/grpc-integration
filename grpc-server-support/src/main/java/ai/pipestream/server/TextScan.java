package ai.pipestream.server;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntPredicate;

/**
 * Literal text scanning that never builds a pattern: case-insensitive search,
 * whole-word search, multi-character splitting and bounded character runs.
 * Matching is ASCII-only for case and word characters, and every method
 * compares chars, so supplementary code points pass through untouched.
 */
public final class TextScan {

    private TextScan() {
    }

    /**
     * Finds {@code needle} in {@code text}, ignoring ASCII case.
     *
     * @param text the text to search
     * @param needle the literal to find; an empty needle is found at {@code from}
     * @param from the offset to start at; a negative offset starts at {@code 0}
     * @return the offset of the first match at or after {@code from}, or {@code -1}
     */
    public static int indexOfIgnoreCase(CharSequence text, CharSequence needle, int from) {
        int length = needle.length();
        for (int i = Math.max(from, 0); i + length <= text.length(); i++) {
            if (regionEqualsIgnoreCase(text, i, needle)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Whether {@code word} occurs in {@code text} with no word character on
     * either side. Case is significant; lower-case the text first to ignore it.
     *
     * @param text the text to search
     * @param word the literal to find; empty never matches
     * @return whether a whole-word occurrence exists
     */
    public static boolean containsWord(CharSequence text, CharSequence word) {
        if (word.length() == 0) {
            return false;
        }
        String haystack = text.toString();
        String needle = word.toString();
        int from = haystack.indexOf(needle);
        while (from >= 0) {
            int end = from + needle.length();
            if ((from == 0 || !isWordChar(haystack.charAt(from - 1)))
                    && (end == haystack.length() || !isWordChar(haystack.charAt(end)))) {
                return true;
            }
            from = haystack.indexOf(needle, from + 1);
        }
        return false;
    }

    /**
     * Whether {@code c} is an ASCII letter, digit or underscore.
     *
     * @param c the char to test
     * @return whether it is a word char
     */
    public static boolean isWordChar(char c) {
        return c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    /**
     * Splits {@code text} around each occurrence of the literal
     * {@code separator}. Empty parts are kept, including a trailing one, and
     * text without the separator is one part.
     *
     * @param text the text to split
     * @param separator the non-empty literal separator
     * @return the parts in order
     */
    public static List<String> splitLiteral(CharSequence text, CharSequence separator) {
        if (separator.length() == 0) {
            throw new IllegalArgumentException("separator must not be empty");
        }
        String source = text.toString();
        String delimiter = separator.toString();
        List<String> parts = new ArrayList<>();
        int start = 0;
        int at;
        while ((at = source.indexOf(delimiter, start)) >= 0) {
            parts.add(source.substring(start, at));
            start = at + delimiter.length();
        }
        parts.add(source.substring(start));
        return parts;
    }

    /**
     * Counts the consecutive chars from {@code from} that pass {@code allowed}.
     *
     * @param text the text to scan
     * @param from the offset to start at, between {@code 0} and the length
     * @param allowed the test each char must pass
     * @return the length of the run, {@code 0} when the first char fails
     */
    public static int runLength(CharSequence text, int from, IntPredicate allowed) {
        int i = from;
        while (i < text.length() && allowed.test(text.charAt(i))) {
            i++;
        }
        return i - from;
    }

    private static boolean regionEqualsIgnoreCase(CharSequence text, int at, CharSequence needle) {
        for (int k = 0; k < needle.length(); k++) {
            if (foldAscii(text.charAt(at + k)) != foldAscii(needle.charAt(k))) {
                return false;
            }
        }
        return true;
    }

    private static char foldAscii(char c) {
        return c >= 'A' && c <= 'Z' ? (char) (c + ('a' - 'A')) : c;
    }
}
