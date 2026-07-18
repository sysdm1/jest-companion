local RunService = game:GetService("RunService")
local Workspace = game:GetService("Workspace")
local ReplicatedStorage = game:GetService("ReplicatedStorage")
local HttpService = game:GetService("HttpService")
local LogService = game:GetService("LogService")
local EncodingService = game:GetService("EncodingService")

local hotReload = require(script.hotReload)
local pathToInstance = require(script.pathToInstance)

local cachedJest: ModuleScript? = nil

local function findJest(): ModuleScript
	if cachedJest and cachedJest.Name == "Jest" and cachedJest:IsDescendantOf(ReplicatedStorage) then
		return cachedJest
	end

	local Jest = ReplicatedStorage:FindFirstChild("Jest", true)
	assert(Jest, "Couldn't find Jest!")
	assert(Jest:IsA("ModuleScript"), "Jest is not a ModuleScript!")
	cachedJest = Jest
	return Jest
end

function getJest(): any
	local Jest = findJest()
	patchJest(Jest)
	hotReload.flush()

	local mod = hotReload.require(Jest)
	return mod
end

local function ensurePatchedModule(parent: Instance, template: ModuleScript): ModuleScript
	local current = parent:FindFirstChild(template.Name)
	if current and current:IsA("ModuleScript") and current.Source == template.Source then
		return current
	end
	if current then
		current:Destroy()
	end

	local replacement = template:Clone()
	replacement.Parent = parent
	return replacement
end

function patchJest(Jest: ModuleScript)
	local Packages = Jest.Parent
	assert(Packages, "Jest has no parent")

	local RobloxShared = Packages:FindFirstChild("RobloxShared")
	assert(RobloxShared, "Jest has no RobloxShared next to it!")

	ensurePatchedModule(RobloxShared, script.patch.getDataModelService)
	ensurePatchedModule(RobloxShared, script.patch.FileSystemService)
	ensurePatchedModule(RobloxShared, script.patch.CoreScriptSyncService)
	ensurePatchedModule(RobloxShared, script.patch.Writeable)
	ensurePatchedModule(Packages, script.patch.ChalkLua)
end

type FreshnessExpectation = {
	instance: string?,
	source: string?,
	studioRoot: string?,
	scriptCount: number?,
	treeSha: string?,
}

type ProbeRequest = {
	runId: string,
	token: string,
	projects: { string },
	freshness: { FreshnessExpectation },
}

type ProbeResult = {
	runId: string,
	token: string,
	matches: boolean,
	reason: string,
}

type TestBody = {
	projects: { string },
	options: {
		[string]: unknown?,
	},
	-- When false, the server has nothing for us to run right now (used by the MCP server, which
	-- keeps the server alive between runs). Absent or true means run as normal.
	run: boolean?,
	-- How many seconds to let the run go before abandoning it (mirrors the server's
	-- --run-timeout). Absent on older servers; we fall back to a default.
	runTimeout: number?,
	-- Unique identity required on every write/result/error request.
	runId: string?,
	-- Exact compiler generation marker sources that must be visible in Studio before running.
	freshness: { FreshnessExpectation }?,
	freshnessTimeout: number?,
	probe: ProbeRequest?,
}

type TestResults = {
	success: boolean,
}

function runTests(body: TestBody): TestResults
	if body.options.clearStudioOutput == true then
		LogService:ClearOutput()
	end
	-- This is a jest-companion transport option, not a Jest runCLI option.
	body.options.clearStudioOutput = nil

	local projects: { Instance } = {}

	for _, project in body.projects do
		local instance = pathToInstance(project)
		assert(instance, `Couldn't find instance for '{project}'`)

		table.insert(projects, instance)
	end

	body.options.setupFiles = { script.setup }

	local Jest = getJest()
	local result = Jest.runCLI(script, body.options, projects):expect()
	return {
		success = result.results.numFailedTestSuites == 0 and result.results.numFailedTests == 0,
	}
end

-- The one-shot CLI and the globally shared MCP broker each have one stable endpoint. Every MCP
-- process submits into the broker's FIFO, so Studio no longer scans a fixed per-agent port pool.
local CLI_URL = "http://127.0.0.1:28860"
local MCP_BROKER_URL = "http://127.0.0.1:28861"
-- Stashed on Workspace so the patched FileSystemService/Writeable modules (which get cloned into
-- the Jest tree, away from this script) know which server to report a run's output back to.
local SERVER_URL_ATTRIBUTE = "__JestCompanion_ServerUrl"
local RUN_ID_ATTRIBUTE = "__JestCompanion_RunId"
local WRITE_COUNT_ATTRIBUTE = "__JestCompanion_WriteCount"
local WRITE_COMPLETED_ATTRIBUTE = "__JestCompanion_WriteCompleted"
local WRITE_ERROR_ATTRIBUTE = "__JestCompanion_WriteError"
local LEASE_ATTRIBUTE = "__JestCompanion_PluginLease"
local PROTOCOL_VERSION = "4"
local leaseId = HttpService:GenerateGUID(false)
Workspace:SetAttribute(LEASE_ATTRIBUTE, leaseId)
-- A fresh plugin-loop identity must not be persisted in the DataModel: saved Workspace
-- attributes are cloned into every Studio window. The lease retires the previous loop during a
-- hot reload, so a local GUID is both stable for this loop and unique across windows/reloads.
local studioId = HttpService:GenerateGUID(false)

local function ownsLease(): boolean
	return Workspace:GetAttribute(LEASE_ATTRIBUTE) == leaseId
end

function poll(url: string, probeResult: ProbeResult?): TestBody?
	local reqSuccess, response = pcall(function()
		return HttpService:RequestAsync({
			Url = `{url}/poll`,
			Method = "POST",
			Body = HttpService:JSONEncode({
				protocolVersion = PROTOCOL_VERSION,
				rojoConnected = Workspace:GetAttribute("__Rojo_ConnectionUrl") ~= nil,
				studioId = studioId,
				placeId = game.PlaceId,
				gameId = game.GameId,
				rojoConnectionUrl = Workspace:GetAttribute("__Rojo_ConnectionUrl"),
				probe = probeResult,
			}),
			Compress = Enum.HttpCompression.None,
			Headers = { ["Content-Type"] = "application/json" },
		})
	end)

	if not reqSuccess then
		-- They aren't running the CLI
		return nil
	end

	if not response.Success then
		error(`Server rejected poll: ({response.StatusCode})\n{response.Body}`)
	end

	if not response.Body then
		error("Server didn't send back anything")
	end

	return HttpService:JSONDecode(response.Body) :: TestBody
end

local sourceHashCache = setmetatable({}, { __mode = "k" })

local function binaryToHex(value: string): string
	local output = table.create(#value)
	for index = 1, #value do
		output[index] = string.format("%02x", string.byte(value, index))
	end
	return table.concat(output)
end

local function sourceHash(instance: LuaSourceContainer): string
	local source = instance.Source
	local cached = sourceHashCache[instance]
	if cached and cached.source == source then
		return cached.hash
	end
	local hash = EncodingService:ComputeStringHash(source, Enum.HashAlgorithm.Sha256)
	sourceHashCache[instance] = { source = source, hash = hash }
	return hash
end

local function sourceContainerClass(instance: Instance): string?
	if instance:IsA("ModuleScript") then
		return "ModuleScript"
	elseif instance:IsA("LocalScript") then
		return "LocalScript"
	elseif instance:IsA("Script") then
		return "Script"
	end
	return nil
end

local function relativeStudioPath(root: Instance, instance: Instance): string
	if root == instance then
		return ""
	end
	local parts = {}
	local current: Instance? = instance
	while current and current ~= root do
		table.insert(parts, 1, current.Name)
		current = current.Parent
	end
	assert(current == root, "source container was not beneath its configured Studio root")
	return table.concat(parts, "/")
end

local function rojoTreeDigest(studioRoot: string): (number, string)
	local root = pathToInstance(studioRoot)
	assert(root, `Rojo Studio root '{studioRoot}' does not exist`)

	local candidates = root:GetDescendants()
	table.insert(candidates, root)
	local entries = {}
	for _, instance in candidates do
		local className = sourceContainerClass(instance)
		if className then
			local sourceContainer = instance :: LuaSourceContainer
			table.insert(entries, {
				path = relativeStudioPath(root, instance),
				className = className,
				sourceLength = #sourceContainer.Source,
				sourceHash = sourceHash(sourceContainer),
			})
		end
	end
	table.sort(entries, function(left, right)
		return left.path < right.path
	end)

	local chunks = table.create(#entries * 3)
	for _, entry in entries do
		table.insert(chunks, `{entry.className}:{#entry.path}:{entry.sourceLength}\n`)
		table.insert(chunks, entry.path)
		table.insert(chunks, entry.sourceHash)
	end
	local digest = EncodingService:ComputeStringHash(table.concat(chunks), Enum.HashAlgorithm.Sha256)
	return #entries, binaryToHex(digest)
end

local function evaluateFreshness(expectations: { FreshnessExpectation }): (boolean, string)
	for _, expectation in expectations do
		if expectation.instance then
			local instance = pathToInstance(expectation.instance)
			if not instance then
				return false, `'{expectation.instance}' does not exist in Studio`
			elseif not instance:IsA("ModuleScript") then
				return false, `'{expectation.instance}' is not a ModuleScript`
			elseif instance.Source ~= expectation.source then
				return false, `'{expectation.instance}' still has an older compiler generation`
			end
		elseif expectation.studioRoot then
			local success, countOrError, treeSha = pcall(rojoTreeDigest, expectation.studioRoot)
			if not success then
				return false, tostring(countOrError)
			end
			if countOrError ~= expectation.scriptCount then
				return false,
					`'{expectation.studioRoot}' has {countOrError} scripts; expected {expectation.scriptCount}`
			end
			if treeSha ~= expectation.treeSha then
				return false, `'{expectation.studioRoot}' has stale or mismatched script Source bytes`
			end
		else
			return false, "server sent an invalid freshness expectation"
		end
	end
	return true, ""
end

local function evaluateProbe(probe: ProbeRequest): ProbeResult
	for _, project in probe.projects do
		if not pathToInstance(project) then
			return {
				runId = probe.runId,
				token = probe.token,
				matches = false,
				reason = `Project '{project}' does not exist in this Studio`,
			}
		end
	end
	local matches, reason = evaluateFreshness(probe.freshness)
	return {
		runId = probe.runId,
		token = probe.token,
		matches = matches,
		reason = reason,
	}
end

local function postJsonWithRetry(url: string, body: unknown, label: string): any
	local lastError = "unknown request failure"
	for attempt = 1, 5 do
		local reqSuccess, response = pcall(function()
			return HttpService:RequestAsync({
				Url = url,
				Method = "POST",
				Body = HttpService:JSONEncode(body),
				Headers = { ["Content-Type"] = "application/json" },
				Compress = Enum.HttpCompression.None,
			})
		end)
		if reqSuccess and response.Success then
			return response
		elseif reqSuccess then
			lastError = `server returned {response.StatusCode}: {response.Body}`
		else
			lastError = tostring(response)
		end
		if attempt < 5 then
			task.wait(0.1 * 2 ^ (attempt - 1))
		end
	end
	error(`Failed to {label} after bounded retries: {lastError}`)
end

function sendResults(url: string, runId: string, results: TestResults, expectedWriteCount: number)
	postJsonWithRetry(`{url}/results`, {
		runId = runId,
		success = results.success,
		expectedWriteCount = expectedWriteCount,
	}, "send test results")
end

function reportError(url: string, runId: string, message: string, expectedWriteCount: number, outputComplete: boolean)
	postJsonWithRetry(`{url}/run-error`, {
		runId = runId,
		message = message,
		expectedWriteCount = expectedWriteCount,
		outputComplete = outputComplete,
	}, "report the test run error")
end

local function acknowledgeStarted(url: string, runId: string): boolean
	local lastError = "unknown request failure"
	for attempt = 1, 5 do
		local reqSuccess, response = pcall(function()
			return HttpService:RequestAsync({
				Url = `{url}/started`,
				Method = "POST",
				Body = HttpService:JSONEncode({ runId = runId, studioId = studioId }),
				Headers = { ["Content-Type"] = "application/json" },
				Compress = Enum.HttpCompression.None,
			})
		end)
		if reqSuccess and response.Success then
			return true
		elseif reqSuccess and response.StatusCode == 425 then
			return false
		elseif reqSuccess then
			lastError = `server returned {response.StatusCode}: {response.Body}`
		else
			lastError = tostring(response)
		end
		if attempt < 5 then
			task.wait(0.1 * 2 ^ (attempt - 1))
		end
	end
	error(`Failed to acknowledge the test start after bounded retries: {lastError}`)
end

local function isRunCancelled(url: string, runId: string): boolean
	local requestSuccess, response = pcall(function()
		return HttpService:RequestAsync({
			Url = `{url}/run-status`,
			Method = "POST",
			Body = HttpService:JSONEncode({ runId = runId, studioId = studioId }),
			Headers = { ["Content-Type"] = "application/json" },
			Compress = Enum.HttpCompression.None,
		})
	end)
	if not requestSuccess or not response.Success or not response.Body then
		return false
	end
	local decodeSuccess, status = pcall(HttpService.JSONDecode, HttpService, response.Body)
	return decodeSuccess and status.cancelled == true
end

-- Used when the server didn't send a runTimeout (an older server). Matches the server's
-- --run-timeout default.
local DEFAULT_RUN_TIMEOUT_SECONDS = 300
local DEFAULT_FRESHNESS_TIMEOUT_SECONDS = 30
local DELIVERY_GRACE_SECONDS = 5

local function waitForFreshness(body: TestBody)
	local expectations = body.freshness or {}
	if #expectations == 0 then
		return
	end

	local timeout = body.freshnessTimeout or DEFAULT_FRESHNESS_TIMEOUT_SECONDS
	local deadline = os.clock() + timeout
	local lastMismatch = "build generation marker has not synced"
	while os.clock() < deadline and ownsLease() do
		local allMatch, mismatch = evaluateFreshness(expectations)
		if allMatch then
			return
		end
		lastMismatch = mismatch
		task.wait(0.1)
	end

	if not ownsLease() then
		error("jest-companion plugin runner was replaced while waiting for fresh output")
	end
	error(`Build output did not sync to Studio within {timeout}s: {lastMismatch}`)
end

local function currentWriteCount(): number
	return Workspace:GetAttribute(WRITE_COUNT_ATTRIBUTE) or 0
end

local function waitForWrites(runId: string, deadline: number): number
	while os.clock() < deadline and ownsLease() do
		if Workspace:GetAttribute(RUN_ID_ATTRIBUTE) ~= runId then
			error("jest-companion run context changed while draining output")
		end
		local writeError = Workspace:GetAttribute(WRITE_ERROR_ATTRIBUTE)
		if writeError then
			error(`Failed to deliver test output: {writeError}`)
		end
		local expected = currentWriteCount()
		local completed = Workspace:GetAttribute(WRITE_COMPLETED_ATTRIBUTE) or 0
		if completed >= expected then
			return expected
		end
		task.wait(0.05)
	end
	error("Timed out while draining test output")
end

function runForServer(url: string, body: TestBody)
	local runId = assert(body.runId, "Server dispatched a run without a run ID")
	local freshSuccess, freshErr = pcall(waitForFreshness, body)
	if not freshSuccess then
		warn(`Test run refused stale output: {freshErr}`)
		local reportSuccess, reportErr = pcall(reportError, url, runId, tostring(freshErr), 0, true)
		if not reportSuccess then
			warn(`Failed to report freshness error: {reportErr}`)
		end
		return
	end

	local startedSuccess, startedOrErr = pcall(acknowledgeStarted, url, runId)
	if not startedSuccess then
		warn(`Failed to start test run: {startedOrErr}`)
		local reportSuccess, reportErr = pcall(reportError, url, runId, tostring(startedOrErr), 0, true)
		if not reportSuccess then
			warn(`Failed to report start acknowledgement error: {reportErr}`)
		end
		return
	elseif not startedOrErr then
		-- Source changed after dispatch. The server reset this run to probe mode, so do not execute
		-- or report against this abandoned dispatch.
		return
	end

	-- Bracket the server's disk snapshot with Studio checks. Rojo can update Source while the
	-- /started request is in flight; without this second check, the server can acknowledge G1 and
	-- Studio can begin running a partially-arrived G2 tree.
	local stillFresh, postStartMismatch = evaluateFreshness(body.freshness or {})
	if not stillFresh then
		local message = `Studio build changed during start acknowledgement: {postStartMismatch}`
		warn(message)
		local reportSuccess, reportErr = pcall(reportError, url, runId, message, 0, true)
		if not reportSuccess then
			warn(`Failed to report post-start freshness error: {reportErr}`)
		end
		return
	end

	-- Tell the patched filesystem/write modules which immutable context belongs to this run only
	-- after the server has revalidated the build and acknowledged the start.
	Workspace:SetAttribute(SERVER_URL_ATTRIBUTE, url)
	Workspace:SetAttribute(RUN_ID_ATTRIBUTE, runId)
	Workspace:SetAttribute(WRITE_COUNT_ATTRIBUTE, 0)
	Workspace:SetAttribute(WRITE_COMPLETED_ATTRIBUTE, 0)
	Workspace:SetAttribute(WRITE_ERROR_ATTRIBUTE, nil)

	-- Run the suite on its own thread and watch it from here. A suite that never finishes (an
	-- unresolved promise, a stuck async test) used to block this loop forever, which killed test
	-- running for EVERY server until the place was reopened — so after the run timeout we abandon
	-- the run, tell its server, and get back to polling.
	local finished = false
	local testsFinished = false
	local reported = false
	local cancelled = false
	local timeout = body.runTimeout or DEFAULT_RUN_TIMEOUT_SECONDS
	local runDeadline = os.clock() + timeout
	local deliveryDeadline = runDeadline + DELIVERY_GRACE_SECONDS
	local runThread = task.spawn(function()
		local success, outputOrErr = xpcall(function()
			return runTests(body)
		end, function(runErr)
			return debug.traceback(tostring(runErr), 2)
		end)
		testsFinished = true
		local drainSuccess, countOrErr = pcall(waitForWrites, runId, deliveryDeadline)
		local expectedWriteCount = if drainSuccess then countOrErr else currentWriteCount()
		if success and drainSuccess then
			local sendSuccess, sendErr = pcall(sendResults, url, runId, outputOrErr, expectedWriteCount)
			if sendSuccess then
				reported = true
			else
				warn(`Failed to send output: {sendErr}`)
				local fallbackMessage = `Tests finished, but result delivery failed: {sendErr}`
				local fallbackSuccess, fallbackErr =
					pcall(reportError, url, runId, fallbackMessage, expectedWriteCount, true)
				if fallbackSuccess then
					reported = true
				else
					warn(`Failed to report result delivery error: {fallbackErr}`)
				end
			end
		else
			local message = if success then countOrErr else outputOrErr
			warn(`Test run error: {message}`)

			local reportSuccess, reportErr =
				pcall(reportError, url, runId, tostring(message), expectedWriteCount, drainSuccess)
			if reportSuccess then
				reported = true
			else
				warn(`Failed to report error: {reportErr}`)
			end
		end
		finished = true
	end)

	local nextCancellationCheck = os.clock()
	while not finished and os.clock() < runDeadline and ownsLease() do
		if os.clock() >= nextCancellationCheck then
			nextCancellationCheck = os.clock() + 0.25
			if isRunCancelled(url, runId) then
				cancelled = true
				break
			end
		end
		task.wait(0.1)
	end
	if not finished and testsFinished then
		while not finished and os.clock() < deliveryDeadline and ownsLease() do
			if os.clock() >= nextCancellationCheck then
				nextCancellationCheck = os.clock() + 0.25
				if isRunCancelled(url, runId) then
					cancelled = true
					break
				end
			end
			task.wait(0.05)
		end
	end

	if cancelled then
		pcall(task.cancel, runThread)
		local message = "Test run was cancelled by its MCP caller"
		warn(message)
		local reportSuccess, reportErr = pcall(reportError, url, runId, message, currentWriteCount(), false)
		if not reportSuccess then
			warn(`Failed to acknowledge cancellation: {reportErr}`)
		end
		return
	end

	if not finished then
		-- Cancellation only lands if the run is parked at a yield point; a busy-loop freezes
		-- Studio outright and nothing can save that.
		pcall(task.cancel, runThread)
		local message = if ownsLease()
			then `Test run didn't finish within {timeout}s`
			else "jest-companion plugin runner was replaced during the run"
		warn(`{message}; abandoning it so other runs can proceed.`)
		if not reported then
			local reportSuccess, reportErr = pcall(reportError, url, runId, message, currentWriteCount(), false)
			if not reportSuccess then
				warn(`Failed to report error: {reportErr}`)
			end
		end
	end
end

local pendingProbeResults: { [string]: ProbeResult } = {}

function loop()
	-- Poll the CLI plus the single globally queued MCP broker.
	local urls = { CLI_URL, MCP_BROKER_URL }
	for _, url in urls do
		local success, bodyOrErr = pcall(poll, url, pendingProbeResults[url])
		if not success then
			warn(`Failed to poll server at {url}: {bodyOrErr}`)
			continue
		end
		pendingProbeResults[url] = nil

		local body = bodyOrErr :: TestBody?
		if body == nil then
			-- That server isn't running; try the next one.
			continue
		end

		if body.probe then
			local probeSuccess, resultOrError = pcall(evaluateProbe, body.probe)
			pendingProbeResults[url] = if probeSuccess
				then resultOrError
				else {
					runId = body.probe.runId,
					token = body.probe.token,
					matches = false,
					reason = `Could not inspect this Studio: {resultOrError}`,
				}
			continue
		end

		-- The server (currently only in MCP mode) can tell us to stay idle when there's no run
		-- pending, so we don't run the whole suite on every poll.
		if body.run == false then
			continue
		end

		runForServer(url, body)
		return
	end
end

if not RunService:IsRunning() then
	local running = true

	-- A reinstall or hot-reload (e.g. drillbit overwriting the .rbxm while Studio is open) starts a
	-- fresh copy of this script but doesn't reliably stop the old one's loop. Stop ours when the
	-- plugin unloads so we don't leave stale loops polling the server every 0.5s forever.
	local pluginRef: Plugin? = plugin
	if pluginRef then
		pluginRef.Unloading:Connect(function()
			running = false
			if ownsLease() then
				Workspace:SetAttribute(LEASE_ATTRIBUTE, nil)
			end
		end)
	end

	while running and ownsLease() do
		loop()
		task.wait(0.5)
	end
end
