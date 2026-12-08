"use strict";

// Local stdin/stdout bridge. Endpoint discovery, auth and HTTP all belong to Microsoft's SDK.
const fs = require("node:fs");

function namedEnum(value, values) {
    return typeof value === "number" ? values[value] : value;
}

function buildView(value, types) {
    if (!value || typeof value !== "object") return null;
    return {
        id: value.id, definition: value.definition && {id: value.definition.id},
        sourceVersion: value.sourceVersion, sourceBranch: value.sourceBranch,
        status: namedEnum(value.status, types.BuildStatus),
        result: namedEnum(value.result, types.BuildResult),
    };
}

function runView(value, types) {
    if (!value || typeof value !== "object") return null;
    return {
        id: value.id, state: namedEnum(value.state, types.RunState),
        result: namedEnum(value.result, types.RunResult),
        ...(value.finalYaml === undefined ? {} : {finalYaml: value.finalYaml}),
    };
}

async function dispatch(req) {
    let ado, buildTypes, pipelinesTypes;
    try {
        ado = require("azure-devops-node-api");
        buildTypes = require("azure-devops-node-api/interfaces/BuildInterfaces");
        pipelinesTypes = require("azure-devops-node-api/interfaces/PipelinesInterfaces");
    } catch {
        return {ok: false, unavailable: true};
    }
    const {organization, auth, token, operation, args, timeoutMs} = req;
    const job = auth === "bearer";
    if (!/^[a-zA-Z0-9][a-zA-Z0-9-]{0,49}$/.test(organization)
            || !["bearer", "pat"].includes(auth) || typeof token !== "string" || !token) {
        return {ok: false};
    }
    const read = operation === "readProperty", write = operation === "writeProperty";
    if (job && !((read && args.key === "runnermeld-host-v1-command")
                 || (write && args.key === "runnermeld-host-v1-fact"))) return {ok: false};
    if ((read || write) && !/^runnermeld-host-v1-(command|fact)$/.test(args.key)) return {ok: false};
    const origin = "https://dev.azure.com";
    const orgUrl = origin + "/" + organization;
    const authHandler = job ? ado.getBearerHandler(token, false) : ado.getPersonalAccessTokenHandler(token, false);
    const prepare = authHandler.prepareRequest.bind(authHandler);
    authHandler.prepareRequest = (options) => {
        // Disallow credentials to a discovered or redirected location outside this org.
        const parts = new URL(options.path, origin);
        if (options.host !== "dev.azure.com" || Number(options.port) !== 443
                || (options.agent?.protocol && options.agent.protocol !== "https:") || parts.origin !== origin
                || parts.pathname.split("/")[1]?.toLowerCase() !== organization.toLowerCase()) {
            throw new Error("Azure SDK destination outside organization");
        }
        prepare(options);
    };
    const connection = new ado.WebApi(orgUrl, authHandler, {
        allowRedirects: false, allowRedirectDowngrade: false,
        allowRetries: false, maxRetries: 0, socketTimeout: timeoutMs,
    });
    let value;
    switch (operation) {
        case "organizationHostedLicense": {
            const task = await connection.getTaskAgentApi(orgUrl);
            value = await task.getTaskHubLicenseDetails("build", false, true);
            break;
        }
        case "listPipelines":
        case "runPipeline":
        case "getRun": {
            const pipelines = await connection.getPipelinesApi(orgUrl);
            if (operation === "listPipelines") {
                const result = await pipelines.listPipelines(args.project);
                value = result?.map(({id, name, revision, folder}) => ({id, name, revision, folder}));
            } else if (operation === "runPipeline") {
                value = runView(await pipelines.runPipeline(args.body, args.project, args.pipelineId), pipelinesTypes);
            } else {
                value = runView(await pipelines.getRun(args.project, args.pipelineId, args.runId), pipelinesTypes);
            }
            break;
        }
        case "getBuild":
        case "cancelBuild":
        case "getTimeline":
        case "readProperty":
        case "writeProperty": {
            const build = await connection.getBuildApi(orgUrl);
            if (operation === "getBuild") {
                value = buildView(await build.getBuild(args.project, args.buildId), buildTypes);
            } else if (operation === "cancelBuild") {
                value = buildView(await build.updateBuild(
                    {status: "cancelling"}, args.project, args.buildId), buildTypes);
            } else if (operation === "getTimeline") {
                const timeline = await build.getBuildTimeline(args.project, args.buildId);
                value = timeline?.records?.map(({type}) => ({type}));
            } else if (read) {
                const properties = await build.getBuildProperties(args.project, args.buildId, [args.key]);
                if (!properties || typeof properties !== "object" || Array.isArray(properties)) {
                    throw new Error("Azure SDK returned malformed Build properties");
                }
                value = properties[args.key] ?? null;
            } else {
                await build.updateBuildProperties({}, [{op: "add", path: "/" + args.key, value: args.wire}],
                                                  args.project, args.buildId);
                value = null;
            }
            break;
        }
        default:
            return {ok: false};
    }
    return {ok: true, value: value ?? null};
}

if (require.main === module) {
    (async () => {
        try {
            const result = await dispatch(JSON.parse(fs.readFileSync(0, "utf8")));
            process.stdout.write(JSON.stringify(result));
        } catch (error) {
            // SDK errors can contain headers, response bodies or pipeline parameters.
            process.stdout.write(JSON.stringify({ok: false,
                status: Number.isInteger(error?.statusCode) ? error.statusCode : null}));
        }
    })();
}

module.exports = {dispatch};
