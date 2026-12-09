package com.contoso.earthquake.source;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Named geographic regions that can be read as source partitions. A region is a latitude/longitude rectangle
 * passed to the USGS query; {@link #GLOBAL} has no bounds. Names are part of the stored offsets: never rename one.
 */
public enum Region {
    GLOBAL(null, null, null, null),
    CONUS(24.4, 49.4, -125.0, -66.9),
    ALASKA(51.0, 71.5, -180.0, -129.0),
    HAWAII(18.5, 22.5, -161.0, -154.0),
    JAPAN(24.0, 46.0, 122.0, 146.0),
    INDONESIA(-11.0, 6.0, 95.0, 141.0),
    CHILE(-56.0, -17.0, -76.0, -66.0),
    MEDITERRANEAN(30.0, 46.0, -6.0, 36.0),
    NEWZEALAND(-48.0, -34.0, 165.0, 179.0);

    private final Double minLatitude;
    private final Double maxLatitude;
    private final Double minLongitude;
    private final Double maxLongitude;

    Region(Double minLatitude, Double maxLatitude, Double minLongitude, Double maxLongitude) {
        this.minLatitude = minLatitude;
        this.maxLatitude = maxLatitude;
        this.minLongitude = minLongitude;
        this.maxLongitude = maxLongitude;
    }

    /** Lower-case name used in the {@code regions} config and as the source partition. */
    public String id() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** FDSN query parameters for this region, e.g. {@code &minlatitude=..}; empty for {@link #GLOBAL}. */
    String queryParameters() {
        if (minLatitude == null) {
            return "";
        }
        return "&minlatitude=" + minLatitude + "&maxlatitude=" + maxLatitude
                + "&minlongitude=" + minLongitude + "&maxlongitude=" + maxLongitude;
    }

    public static Optional<Region> fromId(String id) {
        return Arrays.stream(values()).filter(r -> r.id().equals(id)).findFirst();
    }

    public static List<String> ids() {
        return Arrays.stream(values()).map(Region::id).toList();
    }
}
