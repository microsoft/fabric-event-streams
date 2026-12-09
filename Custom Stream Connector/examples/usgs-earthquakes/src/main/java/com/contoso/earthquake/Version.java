package com.contoso.earthquake;

final class Version {

    private Version() {
    }

    /** Read from the JAR manifest (Implementation-Version), which Maven fills from the pom version. */
    static String get() {
        String version = Version.class.getPackage().getImplementationVersion();
        return version != null ? version : "0.0.0-dev";
    }
}
