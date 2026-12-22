package ai.pipestream.output;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import org.junit.jupiter.api.Test;

class OutputObjectTest {

    @Test
    void copiesBytesHeldInMemory() throws Exception {
        byte[] payload = {1, 2};
        OutputObject object = OutputObject.of("ENG/pages/200.pb", payload, "application/x-protobuf");
        payload[0] = 9;

        ByteArrayOutputStream written = new ByteArrayOutputStream();
        object.content().writeTo(written);

        assertThat(written.toByteArray()).containsExactly(1, 2);
    }

    @Test
    void refusesKeysThatLeaveTheStoreOrNameNothing() {
        for (String key : new String[] {"../escape", "a/../b", "a/.", "/abs", "a//b", "a/", " ", ""}) {
            assertThatThrownBy(() -> OutputObject.of(key, new byte[0], "text/plain")).as("key \"%s\"", key)
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(OutputObject.of("v1..2/a..b.md", new byte[0], "text/plain").key()).isEqualTo("v1..2/a..b.md");
    }
}
