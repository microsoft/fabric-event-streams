package com.contoso.earthquake.localdev;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The Fabric rules the emulator reproduces. Each case mirrors what Eventstream does. */
class FabricSourceEmulatorTest {

    private static FabricSourceEmulator emulator(String configurations, String connection) throws Exception {
        JsonNode node = new ObjectMapper().readTree("""
                {"className":"com.example.X","dataConverter":"JSON",
                 "connection":%s,"configurations":%s}""".formatted(connection, configurations));
        return new FabricSourceEmulator(node);
    }

    private static final String KEY_CONNECTION = "{\"server\":\"https://api\",\"credentialType\":\"Key\",\"key\":\"k1\"}";
    private static final String BASIC_CONNECTION =
            "{\"server\":\"jdbc:x\",\"credentialType\":\"Basic\",\"username\":\"u\",\"password\":\"p\"}";

    @Test
    void wholeValueVariablesAndTopicAreResolved() throws Exception {
        FabricSourceEmulator e = emulator("""
                [{"key":"topic","value":"${es_topic}"},{"key":"url","value":"${server}"},{"key":"user","value":"${username}"},
                 {"key":"pw","value":"${password}"},{"key":"${es_topic}.table","value":"T"}]""", BASIC_CONNECTION);
        Map<String, String> c = e.render("es1");
        assertTrue(e.errors().isEmpty(), e.errors().toString());
        assertEquals("es1", c.get("topic"));
        assertEquals("jdbc:x", c.get("url"));
        assertEquals("u", c.get("user"));
        assertEquals("p", c.get("pw"));
        assertEquals("T", c.get("es1.table"), "${es_topic} is replaced inside keys too");
        assertEquals("com.example.X", c.get("connector.class"));
        assertEquals("1", c.get("tasks.max"), "Fabric runs custom connectors with one task unless configured");
    }

    @Test
    void configurationsCanSetTasksMaxAndJsonOptions() throws Exception {
        FabricSourceEmulator e = emulator("""
                [{"key":"topic","value":"${es_topic}"},{"key":"tasks.max","value":"4"},
                 {"key":"value.converter.schemas.enable","value":"false"}]""", KEY_CONNECTION);
        Map<String, String> c = e.render("es1");
        assertEquals("4", c.get("tasks.max"));
        assertEquals("false", c.get("value.converter.schemas.enable"));
        assertTrue(e.warnings().isEmpty(), e.warnings().toString());
    }

    @Test
    void partialVariableUseIsAnError() throws Exception {
        FabricSourceEmulator e = emulator("[{\"key\":\"topic\",\"value\":\"${es_topic}\"},{\"key\":\"auth\",\"value\":\"Bearer ${key}\"}]", KEY_CONNECTION);
        e.render("es1");
        assertTrue(e.errors().stream().anyMatch(m -> m.contains("entire value")), e.errors().toString());
    }

    @Test
    void credentialMissingForConnectionTypeIsAnError() throws Exception {
        FabricSourceEmulator e = emulator("[{\"key\":\"topic\",\"value\":\"${es_topic}\"},{\"key\":\"pw\",\"value\":\"${password}\"}]", KEY_CONNECTION);
        e.render("es1");
        assertTrue(e.errors().stream().anyMatch(m -> m.contains("silently drop")), e.errors().toString());
    }

    @Test
    void systemPropertiesAreRejected() throws Exception {
        JsonNode node = new ObjectMapper().readTree("""
                {"className":"com.example.X","dataConverter":"JSON","systemProperties":{"topic":"Topic"},
                 "connection":%s,"configurations":[{"key":"topic","value":"${es_topic}"}]}""".formatted(KEY_CONNECTION));
        FabricSourceEmulator e = new FabricSourceEmulator(node);
        e.render("es1");
        assertTrue(e.errors().stream().anyMatch(m -> m.contains("not supported")), e.errors().toString());
    }

    @Test
    void missingTopicIsAnError() throws Exception {
        FabricSourceEmulator e = emulator("[{\"key\":\"a\",\"value\":\"b\"}]", KEY_CONNECTION);
        e.render("es1");
        assertTrue(e.errors().stream().anyMatch(m -> m.contains("destination topic")), e.errors().toString());
    }

    @Test
    void emptyValuesAreDropped() throws Exception {
        FabricSourceEmulator e = emulator("[{\"key\":\"topic\",\"value\":\"${es_topic}\"},{\"key\":\"opt\",\"value\":\"\"}]", KEY_CONNECTION);
        assertNull(e.render("es1").get("opt"));
        assertTrue(e.errors().isEmpty());
    }

    @Test
    void envReferencesInConfigurationsAreAnError() throws Exception {
        FabricSourceEmulator e = emulator("[{\"key\":\"topic\",\"value\":\"${es_topic}\"},{\"key\":\"pw\",\"value\":\"${env:PW}\"}]", KEY_CONNECTION);
        e.render("es1");
        assertTrue(e.errors().stream().anyMatch(m -> m.contains("only works locally")), e.errors().toString());
    }

    @Test
    void settingsSheetListsVariablesAsDesignerDefaults() throws Exception {
        FabricSourceEmulator e = emulator("""
                [{"key":"topic","value":"${es_topic}"},{"key":"api.key","value":"${key}"},{"key":"region","value":"eu"}]""",
                KEY_CONNECTION);
        e.render("es1");
        String sheet = e.settingsSheet();
        String defaults = sheet.substring(sheet.indexOf("Default value"));
        assertTrue(defaults.contains("| `topic` | `${es_topic}` |"), sheet);
        assertTrue(defaults.contains("| `api.key` | `${key}` |"), sheet);
        assertFalse(defaults.contains("`region`"), "only settings with variables become designer defaults");
    }

    @Test
    void basicConnectionNeedsUsernameAndPassword() throws Exception {
        FabricSourceEmulator e = emulator("[{\"key\":\"topic\",\"value\":\"${es_topic}\"}]",
                "{\"server\":\"s\",\"credentialType\":\"Basic\",\"username\":\"u\"}");
        e.render("es1");
        assertTrue(e.errors().stream().anyMatch(m -> m.contains("Basic connection")), e.errors().toString());
    }
}
