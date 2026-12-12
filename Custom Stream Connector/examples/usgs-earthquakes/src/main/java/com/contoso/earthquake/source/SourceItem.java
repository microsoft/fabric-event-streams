package com.contoso.earthquake.source;

import java.time.Instant;

/**
 * One item read from the data source.
 *
 * @param key       Optional record key. Records with the same key land on the same partition of the eventstream topic, which
 *                  preserves their relative order. Use {@code null} if ordering does not matter.
 * @param position  The source position of THIS item (for example a sequence number, LSN, cursor or timestamp).
 *                  It is stored as the Kafka Connect source offset and handed back after a restart, so it must
 *                  be enough to resume reading right after this item.
 * @param timestamp Event time of the item.
 * @param payload   Item content as read from the source. With {@code DataConverter.PASS_THROUGH} these exact bytes
 *                  are delivered; with {@code DataConverter.JSON} {@code RecordFactory} maps the item into a struct.
 */
public record SourceItem(String key, String position, Instant timestamp, byte[] payload) {
}
