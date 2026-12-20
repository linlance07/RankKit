package io.github.linlance07.rankkit.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankStore;
import java.io.IOException;
import java.time.Instant;
import java.util.Objects;

record Message(int schema, String type, String item, String revision, String text,
        String user, String event, String action, String time) {
    private static final ObjectMapper JSON = new ObjectMapper();

    static Message item(String id, String revision, String text) {
        return new Message(1, "item", id, revision, text, null, null, null, Instant.now().toString());
    }

    static Message interaction(String event, String user, String item, String revision, Action action, Instant time) {
        return new Message(1, "interaction", item, revision, null, user, event, action.key(), time.toString());
    }

    String key() {
        return catalog() ? item : user;
    }

    boolean catalog() { return "item".equals(type) || "remove".equals(type); }

    String reference() {
        return revision == null ? item : RankStore.revisionPrefix(item) + revision;
    }

    void validate() {
        if (schema != 1 || !(catalog() || "interaction".equals(type) || "erase".equals(type))) {
            throw new IllegalArgumentException("Unknown RankKit message version or type");
        }
        Instant.parse(Objects.requireNonNull(time));
        if (type.equals("erase")) {
            require(user);
            return;
        }
        require(item);
        if (item.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("NUL is reserved for revision identifiers");
        }
        if (revision != null) {
            require(revision);
        }
        if (type.equals("item")) {
            require(text);
        } else if (type.equals("interaction")) {
            require(user);
            require(event);
            require(action);
        }
    }

    private static void require(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing Kafka event field");
        }
    }

    byte[] encode() {
        validate();
        try {
            return JSON.writeValueAsBytes(this);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot encode Kafka event", failure);
        }
    }

    static Message decode(byte[] bytes) throws IOException {
        Message message = JSON.readValue(bytes, Message.class);
        if (message == null) {
            throw new IllegalArgumentException("Empty Kafka event");
        }
        message.validate();
        return message;
    }
}
