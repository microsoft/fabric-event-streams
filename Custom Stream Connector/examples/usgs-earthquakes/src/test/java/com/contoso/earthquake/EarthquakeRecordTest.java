package com.contoso.earthquake;

import com.contoso.earthquake.source.SourceItem;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Checks that a real USGS GeoJSON feature is flattened into the Earthquake record (struct and pass-through JSON). */
class EarthquakeRecordTest {

    private static final String FEATURE = "{\"type\":\"Feature\",\"properties\":{\"mag\":6.1,\"place\":\"off the east "
            + "coast of Honshu, Japan\",\"time\":1792505459680,\"updated\":1792505554592,\"tz\":null,"
            + "\"url\":\"https://earthquake.usgs.gov/earthquakes/eventpage/us7000abcd\",\"felt\":120,\"cdi\":4.1,"
            + "\"mmi\":null,\"alert\":\"green\",\"status\":\"reviewed\",\"tsunami\":1,\"sig\":620,\"net\":\"us\","
            + "\"code\":\"7000abcd\",\"magType\":\"mww\",\"type\":\"earthquake\",\"title\":\"M 6.1 - off the east coast "
            + "of Honshu, Japan\"},\"geometry\":{\"type\":\"Point\",\"coordinates\":[142.37,38.29,29.5]},"
            + "\"id\":\"us7000abcd\"}";

    private static SourceRecord structRecord(String partition, SourceItem item) {
        return new RecordFactory("eventstream-target", RecordFactory.DataConverter.JSON).create(partition, item);
    }

    @Test
    void passThroughValueIsTheUsgsFeatureUnchanged() {
        SourceItem item = new SourceItem("us7000abcd", "1792505459680|us7000abcd", Instant.ofEpochMilli(1792505459680L),
                FEATURE.getBytes(StandardCharsets.UTF_8));
        SourceRecord record = new RecordFactory("eventstream-target", RecordFactory.DataConverter.PASS_THROUGH)
                .create("japan", item);

        assertEquals(Schema.Type.BYTES, record.valueSchema().type());
        assertEquals("us7000abcd", record.key());
        assertEquals(FEATURE, new String((byte[]) record.value(), StandardCharsets.UTF_8));
        assertEquals(1792505459680L, record.timestamp());
    }

    @Test
    void mapsUsgsFeatureFields() {
        SourceItem item = new SourceItem("us7000abcd", "1792505459680|us7000abcd", Instant.ofEpochMilli(1792505459680L),
                FEATURE.getBytes(StandardCharsets.UTF_8));
        SourceRecord record = structRecord("japan", item);
        Struct s = (Struct) record.value();

        assertEquals("us7000abcd", record.key());
        assertEquals("us7000abcd", s.get("id"));
        assertEquals("japan", s.get("region"));
        assertEquals(new Date(1792505459680L), s.get("time"));
        assertEquals(new Date(1792505554592L), s.get("updated"));
        assertEquals(6.1, s.get("magnitude"));
        assertEquals("mww", s.get("magnitudeType"));
        assertEquals(142.37, s.get("longitude"));
        assertEquals(38.29, s.get("latitude"));
        assertEquals(29.5, s.get("depthKm"));
        assertEquals(620, s.get("significance"));
        assertEquals(120, s.get("felt"));
        assertEquals("green", s.get("alert"));
        assertEquals(true, s.get("tsunami"));
        assertEquals("us", s.get("network"));
        assertTrue(((String) s.get("title")).startsWith("M 6.1"));
        s.validate();
    }

    @Test
    void nullAndMissingFieldsBecomeNull() {
        String sparse = "{\"id\":\"x\",\"properties\":{\"mag\":null,\"time\":1,\"felt\":null,\"alert\":null}}";
        SourceItem item = new SourceItem("x", "1|x", Instant.ofEpochMilli(1), sparse.getBytes(StandardCharsets.UTF_8));
        Struct s = (Struct) structRecord("global", item).value();

        assertNull(s.get("magnitude"));
        assertNull(s.get("felt"));
        assertNull(s.get("alert"));
        assertNull(s.get("latitude"));
        assertNull(s.get("tsunami"));
        s.validate();
    }
}
