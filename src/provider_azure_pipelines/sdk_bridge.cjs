"use strict";

// Local stdin/stdout bridge. Endpoint discovery, auth and HTTP all belong to Microsoft's SDK.
const fs = require("node:fs");
const {createHash} = require("node:crypto");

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

function propertyValue(properties, key) {
    // Build SDK returns an Azure collection envelope containing a typed property bag.
    // A malformed response is unavailable, never an authoritative missing value.
    const record = value => value !== null && typeof value === "object" && !Array.isArray(value);
    if (!record(properties) || !Number.isInteger(properties.count) || properties.count < 0
            || !record(properties.value) || properties.count !== Object.keys(properties.value).length) {
        throw new Error("Azure SDK returned malformed Build properties");
    }
    if (!Object.hasOwn(properties.value, key)) return null;
    const item = properties.value[key];
    if (!record(item) || item.$type !== "System.String" || typeof item.$value !== "string") {
        throw new Error("Azure SDK returned a non-string hosted control property");
    }
    return item.$value;
}

async function findAcceptedBuild(build, pipelines, args, types) {
    // The generated Build API discards pagination headers. Inspect its SDK
    // response; never treat a truncated candidate set as uniquely identified.
    const start = new Date(args.from), end = new Date(args.until);
    if (!Number.isFinite(+start) || !Number.isFinite(+end) || end < start
            || end - start > 390000) throw new Error("Invalid Azure submission time window");
    let complete = false;
    const original = build.rest.get;
    build.rest.get = async function (url, ...rest) {
        const response = await original.call(this, url, ...rest);
        if (new URL(url).pathname.toLowerCase().endsWith("/_apis/build/builds")) {
            const headers = response?.headers;
            complete = !!headers && !headers["x-ms-continuationtoken"];
        }
        return response;
    };
    let rows;
    try {
        rows = await build.getBuilds(args.project, [args.pipelineId], undefined, undefined,
            start, end, undefined, undefined, undefined, undefined, undefined, undefined,
            13, undefined, undefined, undefined, types.BuildQueryOrder.QueueTimeDescending, args.branch);
    } finally {
        build.rest.get = original;
    }
    if (!complete || !Array.isArray(rows) || rows.length > 12) return null;
    const ids = new Set();
    for (const row of rows) {
        const queued = +new Date(row?.queueTime ?? NaN);
        if (!Number.isSafeInteger(row?.id) || row.id <= 0 || row.id >= 2 ** 31
                || ids.has(row.id) || row.definition?.id !== args.pipelineId
                || row.sourceBranch !== args.branch || !Number.isFinite(queued)
                || queued < +start || queued > +end || typeof row.sourceVersion !== "string") return null;
        ids.add(row.id);
    }
    const matches = [];
    for (const row of rows) {
        if (row.sourceVersion !== args.revision) continue;
        const run = await pipelines.getRun(args.project, args.pipelineId, row.id);
        if (run?.id !== row.id || run.pipeline?.id !== args.pipelineId
                || !run.templateParameters || typeof run.templateParameters !== "object") return null;
        const params = run.templateParameters;
        if (params.rmResourceId === args.resourceId && params.rmOperationId === args.operationId
                && typeof params.rmTarget === "string"
                && createHash("sha256").update(params.rmTarget).digest("hex") === args.targetDigest) {
            matches.push(row.id);
        }
    }
    return matches.length === 1 ? matches[0] : null;
}


function usesStandardHost(definition, image) {
    // Check the expanded pipeline, not the branch name or a list of image labels.
    // Any template expansion scheduling another job is not this host contract.
    if (typeof definition !== "string" || definition.length > 512 * 1024) return false;
    const yaml = require("yaml").parse(definition, {maxAliasCount: 0});
    if (!yaml) return false;
    // Azure materializes an implicit stage in its preview YAML.
    const jobs = yaml.stages === undefined ? yaml.jobs
        : !yaml.jobs && Array.isArray(yaml.stages) && yaml.stages.length === 1
            ? yaml.stages[0]?.jobs : null;
    if (!Array.isArray(jobs) || jobs.length !== 1) return false;
    const [job] = jobs;
    return !!job && typeof job.job === "string" && !job.strategy && !job.container
        && !job.pool?.demands && job.pool?.name === "Azure Pipelines" && job.pool?.vmImage === image;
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
        case "hostedPoolOccupancy": {
            const core = await connection.getCoreApi(orgUrl);
            const project = await core.getProject(args.project);
            if (typeof project?.id !== "string" || project.visibility !== 0) {
                // The hosted test uses a private project; public slots have different limits.
                throw new Error("Azure private project was not confirmed");
            }
            const task = await connection.getTaskAgentApi(orgUrl);
            const pools = await task.getAgentPools();
            const hosted = pools?.filter((pool) => pool.isHosted === true);
            if (!hosted?.length || hosted.length > 30
                    || hosted.some((pool) => !Number.isSafeInteger(pool.id))) {
                throw new Error("Azure hosted pool list is unavailable");
            }
            const continuations = new Map();
            const get = task.rest.get.bind(task.rest);
            task.rest.get = async (url, ...input) => {
                const response = await get(url, ...input);
                const id = /[\/]pools[\/](\d+)[\/]jobrequests$/i.exec(new URL(url).pathname)?.[1];
                if (!id) throw new Error("Unexpected Azure job request route");
                continuations.set(Number(id), response?.headers?.["x-ms-continuationtoken"] ?? null);
                return response;
            };
            async function readPool(pool) {
                const rows = [], seen = new Set();
                let continuation;
                for (let pageCount = 0; pageCount < 20; pageCount++) {
                    continuations.delete(pool.id);
                    const page = await task.getAgentRequests(pool.id, 100, continuation);
                    if (!Array.isArray(page) || !continuations.has(pool.id))
                        throw new Error("Invalid Azure hosted pool page");
                    if (!page.length) return rows; // Azure still supplies a marker on an empty page.
                    rows.push(...page);
                    const next = continuations.get(pool.id);
                    if (!next) {
                        if (page.length >= 100) throw new Error("Azure hosted pool truncated");
                        return rows;
                    }
                    if (typeof next !== "string" || seen.has(next))
                        throw new Error("Azure hosted pool continuation repeated");
                    seen.add(next);
                    continuation = next;
                }
                throw new Error("Azure hosted pool observation is incomplete");
            }
            const pages = await Promise.all(hosted.map(readPool));
            const requests = pages.flat().filter((row) => !row?.finishTime).map((row) => {
                if (!Number.isSafeInteger(row?.requestId) || !Number.isSafeInteger(row?.poolId))
                    throw new Error("Azure hosted pool request identity is unavailable");
                return {id: row.requestId, poolId: row.poolId, projectId: row.scopeId,
                        buildId: row.owner?.id, pipelineId: row.definition?.id, planType: row.planType};
            });
            value = {projectId: project.id, requests};
            break;
        }
        case "findAcceptedBuild": {
            const build = await connection.getBuildApi(orgUrl);
            const pipelines = await connection.getPipelinesApi(orgUrl);
            value = await findAcceptedBuild(build, pipelines, args, buildTypes);
            break;
        }
        case "pipelineSource": {
            const build = await connection.getBuildApi(orgUrl);
            const definition = await build.getDefinition(args.project, args.pipelineId);
            const repo = definition?.repository;
            if (definition?.id !== args.pipelineId || !Number.isSafeInteger(definition?.revision)
                    || definition.revision <= 0 || !repo?.id) throw new Error("Invalid Azure pipeline source");
            const pipelineVersion = definition.revision;
            if (repo.type === "GitHub") {
                value = {githubRepository: repo.id, pipelineVersion};
            } else if (repo.type === "TfsGit") {
                const git = await connection.getGitApi(orgUrl);
                const repository = await git.getRepository(repo.id, args.project);
                const branch = repository?.defaultBranch;
                if (repository?.id !== repo.id || !branch?.startsWith("refs/heads/"))
                    throw new Error("Azure repository default branch is unavailable");
                const refs = await git.getRefs(repo.id, args.project, branch.slice(5));
                const matches = refs?.filter(ref => ref.name === branch);
                if (matches?.length !== 1) throw new Error("Azure repository HEAD is unavailable");
                value = {branch, commit: matches[0].objectId, pipelineVersion};
            } else {
                throw new Error("Azure pipeline source provider is unsupported");
            }
            break;
        }
        case "previewStandardHost": {
            const pipelines = await connection.getPipelinesApi(orgUrl);
            const preview = await pipelines.preview(args.body, args.project, args.pipelineId, args.pipelineVersion);
            value = usesStandardHost(preview?.finalYaml, args.body.templateParameters.rmHost);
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
                value = runView(await pipelines.runPipeline(args.body, args.project, args.pipelineId, args.pipelineVersion ?? undefined), pipelinesTypes);
            } else {
                value = runView(await pipelines.getRun(args.project, args.pipelineId, args.runId), pipelinesTypes);
            }
            break;
        }
        case "readMailbox":
        case "getBuild":
        case "cancelBuild":
        case "getTimeline":
        case "readProperty":
        case "writeProperty": {
            const build = await connection.getBuildApi(orgUrl);
            if (operation === "readMailbox") {
                // One connection and one Build Properties response for both signed lanes.
                // Hosted job bearer credentials cannot call this operation.
                const commandKey = "runnermeld-host-v1-command";
                const factKey = "runnermeld-host-v1-fact";
                const b = await build.getBuild(args.project, args.buildId);
                const properties = await build.getBuildProperties(args.project, args.buildId, [commandKey, factKey]);
                value = {build: buildView(b, buildTypes),
                    command: propertyValue(properties, commandKey), fact: propertyValue(properties, factKey)};
            } else if (operation === "getBuild") {
                value = buildView(await build.getBuild(args.project, args.buildId), buildTypes);
            } else if (operation === "cancelBuild") {
                value = buildView(await build.updateBuild(
                    {status: "cancelling"}, args.project, args.buildId), buildTypes);
            } else if (operation === "getTimeline") {
                const timeline = await build.getBuildTimeline(args.project, args.buildId);
                value = timeline?.records?.map(({type}) => ({type}));
            } else if (read) {
                const properties = await build.getBuildProperties(args.project, args.buildId, [args.key]);
                value = propertyValue(properties, args.key);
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

module.exports = {dispatch, propertyValue, findAcceptedBuild, usesStandardHost};
