package io.github.linlance07.rankkit.redis;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.Interaction;
import io.github.linlance07.rankkit.Profile;
import io.github.linlance07.rankkit.RankStore;
import io.github.linlance07.rankkit.UserState;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/** Length-delimited generation metadata and big-endian float32 vectors. */
record StateCodec(String version, RankStore.Context context) {
    private static final int SCHEMA = 1;

    String generation() {
        byte[] rules = encode(out -> {
            out.writeUTF(context.halfLife().toString());
            out.writeUTF(context.historyWindow().toString());
            out.writeInt(context.historyLimit());
            for (var entry : context.weights().entrySet().stream()
                    .sorted(Map.Entry.comparingByKey(Comparator.comparing(Action::key))).toList()) {
                out.writeUTF(entry.getKey().key());
                out.writeDouble(entry.getValue());
            }
        });
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(rules));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private byte[] encode(Writer writer) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(SCHEMA);
            out.writeUTF(version);
            out.writeInt(context.dimensions());
            writer.write(out);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot encode Redis state", e);
        }
        return bytes.toByteArray();
    }

    private DataInputStream open(byte[] bytes) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        if (in.readInt() != SCHEMA || !version.equals(in.readUTF()) || in.readInt() != context.dimensions()) {
            throw new IllegalStateException("Incompatible Redis schema, model or dimensions");
        }
        return in;
    }

    byte[] vector(float[] values) {
        return encode(out -> writeVector(out, values));
    }

    private void writeVector(DataOutputStream out, float[] values) throws IOException {
        if (values.length != context.dimensions()) {
            throw new IllegalArgumentException("Unexpected vector dimensions");
        }
        for (float value : values) {
            if (!Float.isFinite(value)) {
                throw new IllegalArgumentException("Non-finite vector");
            }
            out.writeFloat(value);
        }
    }

    private float[] readVector(DataInputStream in) throws IOException {
        float[] values = new float[context.dimensions()];
        for (int i = 0; i < values.length; i++) {
            values[i] = in.readFloat();
            if (!Float.isFinite(values[i])) {
                throw new IllegalStateException("Non-finite Redis vector");
            }
        }
        return values;
    }

    float[] vector(byte[] bytes) {
        try (var in = open(bytes)) {
            float[] values = readVector(in);
            if (in.available() != 0) {
                throw new IllegalStateException("Unexpected vector length");
            }
            return values;
        } catch (IOException e) {
            throw new UncheckedIOException("Invalid Redis vector", e);
        }
    }

    byte[] state(UserState state) {
        return encode(out -> {
            writeVector(out, state.profile().vector());
            out.writeDouble(state.profile().norm());
            for (var events : List.of(state.history(), state.evicted())) {
                out.writeInt(events.size());
                for (Interaction event : events) {
                    out.writeUTF(event.eventId());
                    out.writeUTF(event.itemId());
                    out.writeUTF(event.action().key());
                    out.writeLong(event.occurredAt().getEpochSecond());
                    out.writeInt(event.occurredAt().getNano());
                }
            }
        });
    }

    UserState state(String user, byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        try (var in = open(bytes)) {
            Profile profile = new Profile(readVector(in), in.readDouble());
            var history = events(user, in);
            var evicted = events(user, in);
            if (history.isEmpty() || in.available() != 0 || !Double.isFinite(profile.norm()) || profile.norm() < 0) {
                throw new IllegalStateException("Invalid Redis profile");
            }
            return new UserState(history, evicted, profile);
        } catch (IOException e) {
            throw new UncheckedIOException("Invalid Redis profile", e);
        }
    }

    private List<Interaction> events(String user, DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > context.historyLimit()) {
            throw new IllegalStateException("Invalid Redis history length");
        }
        List<Interaction> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            events.add(new Interaction(in.readUTF(), user, in.readUTF(), Action.of(in.readUTF()),
                    Instant.ofEpochSecond(in.readLong(), in.readInt())));
        }
        return List.copyOf(events);
    }
}
