package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class MeasuredContentTest {

    private static final byte[] HELLO = "hello".getBytes(StandardCharsets.UTF_8);

    @Test
    void measuresBytesAndStreamsAlike() throws Exception {
        MeasuredContent held = MeasuredContent.of(HELLO);
        MeasuredContent streamed = MeasuredContent.measure(out -> {
            out.write('h');
            out.write(HELLO, 1, 4);
        });

        assertThat(held.size()).isEqualTo(5);
        assertThat(held.sha1()).isEqualTo("sha1:VL2MMHO4YXUKFWV63YHTWSBM3GXKSQ2N");
        assertThat(streamed.size()).isEqualTo(held.size());
        assertThat(streamed.sha1()).isEqualTo(held.sha1());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        streamed.writeTo(out);
        assertThat(out.toByteArray()).isEqualTo(HELLO);
        assertThat(MeasuredContent.EMPTY.size()).isZero();
    }

    @Test
    void copiesBytes() throws Exception {
        byte[] bytes = HELLO.clone();
        MeasuredContent content = MeasuredContent.of(bytes);
        bytes[0] = 'j';

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        content.writeTo(out);
        assertThat(out.toByteArray()).isEqualTo(HELLO);
    }

    @Test
    void failsWhenItWritesAnotherLength() {
        MeasuredContent content = new MeasuredContent(6, "", out -> out.write(HELLO));

        assertThatThrownBy(() -> content.writeTo(new ByteArrayOutputStream())).isInstanceOf(IOException.class)
                .hasMessage("a content measured as 6 bytes was written as 5");
    }
}
