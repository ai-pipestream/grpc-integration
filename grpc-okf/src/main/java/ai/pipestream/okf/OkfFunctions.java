package ai.pipestream.okf;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.types.CelType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.values.CelByteString;
import dev.cel.runtime.CelFunctionBinding;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import opennlp.tools.util.StringUtil;

/** The {@code okf.*} CEL functions OKF rules can call. */
public final class OkfFunctions {

    private OkfFunctions() {
    }

    /**
     * The function declarations.
     *
     * @return one declaration per function
     */
    public static List<CelFunctionDecl> declarations() {
        return List.of(
                global("okf.segment", "okf_segment_string", SimpleType.STRING, SimpleType.STRING),
                global("okf.sha256Hex", "okf_sha256hex_bytes", SimpleType.STRING, SimpleType.BYTES),
                global("okf.titleCase", "okf_titlecase_string", SimpleType.STRING, SimpleType.STRING),
                global("okf.enumName", "okf_enumname_dyn_string", SimpleType.STRING, SimpleType.DYN,
                        SimpleType.STRING),
                global("okf.iso", "okf_iso_timestamp", SimpleType.STRING, SimpleType.TIMESTAMP),
                global("okf.double", "okf_double_double", SimpleType.STRING, SimpleType.DOUBLE));
    }

    /**
     * The function bindings.
     *
     * @return one binding per overload
     */
    public static List<CelFunctionBinding> bindings() {
        return List.of(
                CelFunctionBinding.from("okf_segment_string", String.class, OkfPaths::segment),
                CelFunctionBinding.from("okf_sha256hex_bytes", Object.class, OkfFunctions::sha256Hex),
                CelFunctionBinding.from("okf_titlecase_string", String.class, OkfFunctions::titleCase),
                CelFunctionBinding.from("okf_enumname_dyn_string", Object.class, String.class,
                        OkfFunctions::enumName),
                CelFunctionBinding.from("okf_iso_timestamp", Object.class, OkfFunctions::iso),
                CelFunctionBinding.from("okf_double_double", Double.class, value -> Double.toString(value)));
    }

    private static CelFunctionDecl global(String name, String overload, CelType result, CelType... args) {
        return CelFunctionDecl.newFunctionDeclaration(name,
                CelOverloadDecl.newGlobalOverload(overload, result, List.of(args)));
    }

    /**
     * Lowercase hex SHA-256 of bytes.
     *
     * @param bytes the bytes, as CEL passes them
     * @return the digest
     */
    static String sha256Hex(Object bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw(bytes)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static byte[] raw(Object bytes) {
        if (bytes instanceof ByteString value) {
            return value.toByteArray();
        }
        if (bytes instanceof CelByteString value) {
            return value.toByteArray();
        }
        if (bytes instanceof byte[] value) {
            return value;
        }
        throw new IllegalArgumentException("okf.sha256Hex takes bytes, not " + bytes.getClass().getName());
    }

    /**
     * Title case of a snake_case kind: {@code list_item} becomes {@code List Item}.
     *
     * @param kind the kind
     * @return the title, {@code Entity} when blank
     */
    static String titleCase(String kind) {
        if (kind.isBlank()) {
            return "Entity";
        }
        StringBuilder out = new StringBuilder();
        for (String part : StringUtil.split(kind, '_', -1)) {
            if (part.isEmpty()) {
                continue;
            }
            if (!out.isEmpty()) {
                out.append(' ');
            }
            out.append(Character.toUpperCase(part.charAt(0)));
            out.append(part.substring(1).toLowerCase(Locale.ROOT));
        }
        return out.toString();
    }

    /**
     * Name of the value an enum field holds.
     *
     * @param message the message
     * @param field the enum field's name
     * @return the value's name, or its number when the enum has no such value
     */
    static String enumName(Object message, String field) {
        if (!(message instanceof Message value)) {
            throw new IllegalArgumentException("okf.enumName takes a message, not " + message.getClass().getName());
        }
        FieldDescriptor descriptor = value.getDescriptorForType().findFieldByName(field);
        if (descriptor == null || descriptor.getType() != FieldDescriptor.Type.ENUM || descriptor.isRepeated()) {
            throw new IllegalArgumentException(value.getDescriptorForType().getFullName()
                    + " has no singular enum field " + field);
        }
        return ((EnumValueDescriptor) value.getField(descriptor)).getName();
    }

    /**
     * ISO-8601 UTC form of a timestamp, as OKF frontmatter writes it.
     *
     * @param timestamp the timestamp, as CEL passes it
     * @return the text
     */
    static String iso(Object timestamp) {
        return OkfYaml.iso(instant(timestamp));
    }

    private static Instant instant(Object timestamp) {
        if (timestamp instanceof Timestamp value) {
            return Instant.ofEpochSecond(value.getSeconds(), value.getNanos());
        }
        if (timestamp instanceof Instant value) {
            return value;
        }
        throw new IllegalArgumentException("okf.iso takes a timestamp, not " + timestamp.getClass().getName());
    }
}
