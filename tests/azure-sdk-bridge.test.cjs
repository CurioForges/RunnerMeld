"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const {propertyValue} = require("../src/provider_azure_pipelines/sdk_bridge.cjs");

test("decode the typed Build Properties envelope returned by the Azure SDK", () => {
    const key = "runnermeld-host-v1-command";
    assert.equal(propertyValue({count: 1, value: {
        [key]: {$type: "System.String", $value: "signed-command"},
    }}, key), "signed-command");
    assert.equal(propertyValue({count: 0, value: {}}, key), null);
    for (const malformed of [
        null, {}, {count: 1, value: {}}, {count: 0, value: []},
        {count: 1, value: {[key]: {$type: "System.Int32", $value: 123}}},
        {count: 1, value: {[key]: "raw"}},
    ]) {
        assert.throws(() => propertyValue(malformed, key));
    }
});
