package com.contoso.earthquake;

import com.contoso.earthquake.source.SourceItem;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Shows what each Data converter component setting does with each record shape. Read this together with README
 * "Choose the output format".
 */
class DataConverterTest {

    private static final byte[] PAYLOAD = "{\"orderId\":42,\"amount\":9.5}".getBytes(StandardCharsets.UTF_8);
    private static final SourceItem ITEM = new SourceItem("k1", "1", Instant.EPOCH, PAYLOAD);

    private static byte[] serialize(RecordFactory.DataConverter recordShape, RecordFactory.DataConverter fabricSetting) {
        SourceRecord record = new RecordFactory("t", recordShape).create("p0", ITEM);
        Converter converter = PlatformContractTest.converterFor(fabricSetting);
        return converter.fromConnectData(record.topic(), record.valueSchema(), record.value());
    }

    @Test
    void passThroughDeliversTheOriginalBytesUnchanged() {
        byte[] out = serialize(RecordFactory.DataConverter.PASS_THROUGH, RecordFactory.DataConverter.PASS_THROUGH);
        assertArrayEquals(PAYLOAD, out);
    }

    @Test
    void jsonWritesStructsAsJsonWithSchemaEnvelope() {
        String out = new String(serialize(RecordFactory.DataConverter.JSON, RecordFactory.DataConverter.JSON), StandardCharsets.UTF_8);
        assertTrue(out.startsWith("{\"schema\":"), out);
        assertTrue(out.contains("\"payload\":{"), out);
    }

    @Test
    void structuredRecordsFailWithThePassThroughConverter() {
        // This is the runtime failure a customer sees when the Fabric Data converter component is left at its default.
        DataException e = assertThrows(DataException.class,
                () -> serialize(RecordFactory.DataConverter.JSON, RecordFactory.DataConverter.PASS_THROUGH));
        assertTrue(e.getMessage().contains("ByteArrayConverter"), e.getMessage());
    }

    @Test
    void rawBytesWithTheJsonConverterArriveBase64Encoded() {
        String out = new String(serialize(RecordFactory.DataConverter.PASS_THROUGH, RecordFactory.DataConverter.JSON), StandardCharsets.UTF_8);
        assertTrue(out.contains("\"type\":\"bytes\""), out);
        assertTrue(!out.contains("orderId"), "Payload should be Base64, not readable JSON: " + out);
    }
}
