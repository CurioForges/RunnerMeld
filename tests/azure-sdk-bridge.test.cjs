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

test("recover only one exact Run from a complete and bounded Azure Build listing", async () => {
    const {findAcceptedBuild} = require("../src/provider_azure_pipelines/sdk_bridge.cjs");
    const {createHash} = require("node:crypto");
    const at = "2026-12-08T14:30:00Z", branch = "refs/heads/dot/azure-host-probe";
    const revision = "a".repeat(40);
    const args = {project: "runner", pipelineId: 1, branch, revision, resourceId: "a-resource",
        operationId: "original-start", targetDigest: createHash("sha256").update("encoded-target").digest("hex"),
        from: "2026-12-08T14:29:00Z", until: "2026-12-08T14:34:00Z"};
    const types = {BuildQueryOrder: {QueueTimeDescending: 4}};
    const b = id => ({id, definition: {id: 1}, sourceBranch: branch, sourceVersion: revision, queueTime: at});
    const run = id => ({id, pipeline: {id: 1}, templateParameters: {rmResourceId: args.resourceId,
        rmOperationId: args.operationId, rmTarget: "encoded-target"}});
    let rows = [b(75)], headers = {}, lookups = [];
    const rest = {get: async () => ({headers})};
    const original = rest.get;
    const sdk = {rest, async getBuilds(...request) {
        assert.equal(request[16], 4);
        assert.equal(request[17], branch);
        await this.rest.get("https://dev.azure.com/org/runner/_apis/build/builds");
        return rows;
    }};
    let actual = run;
    const pipelines = {async getRun(_project, _pipeline, id) { lookups.push(id); return actual(id); }};
    const recover = () => findAcceptedBuild(sdk, pipelines, args, types);
    assert.equal(await recover(), 75);
    assert.equal(rest.get, original);

    lookups = [];
    headers = {"x-ms-continuationtoken": "more"};
    assert.equal(await recover(), null);
    assert.deepEqual(lookups, []);
    headers = {};
    rows = [b(75), b(76)];
    assert.equal(await recover(), null);
    actual = id => id === 76 ? {...run(id), templateParameters: {rmOperationId: "other"}} : run(id);
    assert.equal(await recover(), 75);
    actual = id => ({...run(id), templateParameters: {...run(id).templateParameters, rmTarget: "different"}});
    assert.equal(await recover(), null);
    rows = [{...b(75), queueTime: "2026-12-08T14:28:58Z"}];
    assert.equal(await recover(), null);
    rows = Array.from({length: 13}, (_, i) => b(i + 1));
    assert.equal(await recover(), null);
    rows = [b(75)];
    actual = id => ({...run(id), id: 76});
    assert.equal(await recover(), null);
    assert.equal(rest.get, original);
});

test("expanded YAML must use a single standard Azure Pipelines host", () => {
    const {usesStandardHost} = require("../src/provider_azure_pipelines/sdk_bridge.cjs");
    const raw = "jobs:\n- job: Host\n  pool:\n    name: Azure Pipelines\n    vmImage: macOS-26\n";
    assert.equal(usesStandardHost(raw, "macOS-26"), true);
    assert.equal(usesStandardHost("stages:\n- stage: implicit\n" + raw.split("\n").map(line => "  " + line).join("\n"), "macOS-26"), true);
    assert.equal(usesStandardHost(raw, "windows-2022"), false);
    assert.equal(usesStandardHost(raw.replace("Azure Pipelines", "GitHub-hosted"), "macOS-26"), false);
    assert.equal(usesStandardHost(raw + "- job: Extra\n", "macOS-26"), false);
});
