package com.contoso.earthquake;

import org.apache.kafka.connect.connector.Connector;
import org.apache.kafka.connect.source.SourceConnector;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs after {@code mvn verify} has built the upload zip and replays what the service does when the package is
 * uploaded to Fabric: load every JAR in the zip in an isolated class loader, discover concrete {@link SourceConnector}
 * classes (ServiceLoader first, JAR scanning as fallback) and require EXACTLY ONE. Fabric rejects the upload with
 * "must contain exactly one package configuration. Found N." otherwise.
 *
 * <p>Like the service, JARs are taken from anywhere in the zip (folders such as {@code name/lib/} are fine) and
 * flattened by file name. For this project's own build, the zip must also be flat and free of Kafka/SLF4J JARs: good
 * hygiene that the kit's packaging guarantees. For a package built elsewhere ({@code -Dpackage.external=true}, set by
 * {@code local-e2e -PluginZip}), those are reported as warnings in {@value #WARNINGS_FILE} instead, because Fabric
 * accepts and runs such packages.</p>
 */
class PackageDiscoveryIT {

    static final String WARNINGS_FILE = "target/fabric/package-warnings.txt";

    /** Libraries the runtime provides. Bundled copies are mostly ignored, except plugin classes such as JsonConverter. */
    private static final String RUNTIME_PROVIDED_JAR =
            "(kafka-clients|connect-api|connect-runtime|connect-json|connect-transforms|slf4j-api)-\\d.*\\.jar";

    private static boolean external() {
        return Boolean.getBoolean("package.external");
    }

    @BeforeAll
    static void clearWarnings() throws IOException {
        Files.deleteIfExists(Path.of(WARNINGS_FILE));
    }

    private static void warn(String message) throws IOException {
        Path file = Path.of(WARNINGS_FILE);
        Files.createDirectories(file.getParent());
        Files.writeString(file, "- " + message + System.lineSeparator(),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    @Test
    void uploadPackageContainsExactlyOneSourceConnector() throws Exception {
        Path zip = findUploadZip();
        Path extractDir = Files.createTempDirectory("package-discovery");
        List<Path> jars = extractJars(zip, extractDir);
        assertFalse(jars.isEmpty(), "No JARs found in " + zip);

        Set<String> connectors = discoverSourceConnectors(jars);

        assertEquals(1, connectors.size(),
                "Fabric requires exactly one SourceConnector per package, found " + connectors.size() + ": " + connectors
                        + ". Remove extra META-INF/services registrations, exclude dependencies that ship their own "
                        + "connectors, or make helper base classes abstract.");
        Path fabricSource = Path.of(System.getProperty("fabric.source", "local/fabric-source.json"));
        String declared = new com.fasterxml.jackson.databind.ObjectMapper()
                .readTree(fabricSource.toFile()).path("className").asText();
        assertEquals(connectors.iterator().next(), declared,
                fabricSource + " className must be the connector class in the package");
    }

    @Test
    void packageDoesNotBundleKafka() throws IOException {
        List<String> bundled = new ArrayList<>();
        try (ZipInputStream in = new ZipInputStream(Files.newInputStream(findUploadZip()))) {
            ZipEntry entry;
            while ((entry = in.getNextEntry()) != null) {
                String name = entry.getName().substring(entry.getName().lastIndexOf('/') + 1);
                if (name.matches(RUNTIME_PROVIDED_JAR)) {
                    bundled.add(entry.getName());
                }
            }
        }
        if (external()) {
            for (String jar : bundled) {
                warn(jar.contains("slf4j-api")
                        ? jar + " is provided by the runtime. SLF4J classes always come from the runtime, so this copy "
                                + "is unused; you can remove it."
                        : jar + " is provided by the runtime. Kafka classes mostly come from the runtime, but plugin "
                                + "classes in this JAR (for example JsonConverter in connect-json) would come from the "
                                + "package. Remove it unless you need exactly that version.");
            }
        } else {
            assertTrue(bundled.isEmpty(), "The runtime provides Kafka and SLF4J; remove " + bundled
                    + " from the package (<scope>provided</scope> in Maven, compileOnly in Gradle).");
        }
    }

    private static Path findUploadZip() {
        String path = System.getProperty("package.zip");
        if (path == null) {
            throw new IllegalStateException("package.zip system property not set; run through 'mvn verify'");
        }
        Path zip = Path.of(path);
        if (!Files.exists(zip)) {
            throw new IllegalStateException(zip + " not found; run 'mvn verify'");
        }
        return zip;
    }

    /** Like the service: every JAR anywhere in the zip, flattened by file name (a later duplicate replaces an earlier one). */
    private static List<Path> extractJars(Path zip, Path dir) throws IOException {
        List<Path> jars = new ArrayList<>();
        Set<String> names = new HashSet<>();
        try (ZipInputStream in = new ZipInputStream(Files.newInputStream(zip))) {
            ZipEntry entry;
            while ((entry = in.getNextEntry()) != null) {
                if (!entry.isDirectory() && entry.getName().toLowerCase(Locale.ROOT).endsWith(".jar")) {
                    String name = Path.of(entry.getName()).getFileName().toString();
                    Path target = dir.resolve(name);
                    Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING);
                    if (names.add(name)) {
                        jars.add(target);
                    } else {
                        warn("More than one " + name + " in the package. Fabric's upload check keeps only the last "
                                + "one, while the runtime loads all of them. Keep a single copy.");
                    }
                }
            }
        }
        return jars;
    }

    /**
     * Same algorithm as the service. Kafka (connect-api, kafka-clients, slf4j) is supplied by a parent loader that
     * contains nothing else, like the managed runtime where Kafka is provided.
     */
    private static Set<String> discoverSourceConnectors(List<Path> jars) throws Exception {
        URL[] kafka = {
                codeSource(Connector.class), codeSource(org.apache.kafka.common.config.ConfigDef.class),
                codeSource(org.slf4j.Logger.class), codeSource(org.slf4j.impl.StaticLoggerBinder.class)};
        URL[] packageJars = new URL[jars.size()];
        for (int i = 0; i < jars.size(); i++) {
            packageJars[i] = jars.get(i).toUri().toURL();
        }

        Set<String> found = new LinkedHashSet<>();
        try (URLClassLoader kafkaLoader = new URLClassLoader(kafka, ClassLoader.getPlatformClassLoader());
             URLClassLoader loader = new URLClassLoader(packageJars, kafkaLoader)) {
            Class<?> sourceConnectorType = kafkaLoader.loadClass(SourceConnector.class.getName());

            try {
                for (Object connector : ServiceLoader.load(sourceConnectorType, loader)) {
                    found.add(connector.getClass().getName());
                }
            } catch (ServiceConfigurationError e) {
                throw new AssertionError("A META-INF/services entry cannot be loaded: " + e.getMessage(), e);
            }

            if (found.isEmpty()) {
                for (Path jar : jars) {
                    scanJar(jar, loader, sourceConnectorType, found);
                }
            }
        }
        return found;
    }

    private static void scanJar(Path jar, ClassLoader loader, Class<?> type, Set<String> found) throws IOException {
        try (JarFile file = new JarFile(jar.toFile())) {
            Enumeration<JarEntry> entries = file.entries();
            while (entries.hasMoreElements()) {
                String name = entries.nextElement().getName();
                if (name.endsWith(".class") && !name.contains("$") && name.contains("Connector")) {
                    try {
                        Class<?> c = loader.loadClass(name.replace('/', '.').replace(".class", ""));
                        if (type.isAssignableFrom(c) && !Modifier.isAbstract(c.getModifiers()) && !c.isInterface()) {
                            found.add(c.getName());
                        }
                    } catch (Throwable ignored) {
                        // Same as the service: classes that cannot be loaded are skipped.
                    }
                }
            }
        }
    }

    private static URL codeSource(Class<?> c) {
        return c.getProtectionDomain().getCodeSource().getLocation();
    }

    /** This project's packaging puts all JARs at the root. Fabric also accepts folders, so external zips may use them. */
    @Test
    void zipHasNoNestedFolders() throws IOException {
        if (external()) {
            return;
        }
        try (InputStream in = Files.newInputStream(findUploadZip()); ZipInputStream zin = new ZipInputStream(in)) {
            ZipEntry entry;
            while ((entry = zin.getNextEntry()) != null) {
                assertTrue(!entry.getName().contains("/"), "Package entries must be at the zip root: " + entry.getName());
            }
        }
    }
}
