--!nocheck
-- thank you einsteinK
-- https://devforum.roblox.com/t/61917/8

local hotReload = {}

local function assertf(c, m, ...)
	if c then
		return
	end
	error(m:format(...), 0)
end

local loading, ERR = {}, {}
-- Module exports and their mutable state are intentionally discarded between test runs, but the
-- bytecode produced by loadstring is safe to retain. Re-executing an unchanged compiled chunk in
-- a fresh environment gives every run fresh exports without paying the parser cost again.
local compiled = setmetatable({}, { __mode = "k" })
local globalTable = {}

function hotReload.flush()
	table.clear(loading)
	table.clear(globalTable)
end

function hotReload.require(mod)
	local cached = loading[mod]
	while cached == false do
		wait()
		cached = loading[mod]
	end
	assertf(cached ~= ERR, "Error while loading module")
	if cached then
		return cached
	end
	local source = mod.Source
	local compiledEntry = compiled[mod]
	local moduleFunction, compileError
	if compiledEntry and compiledEntry.source == source then
		moduleFunction = compiledEntry.moduleFunction
	else
		moduleFunction, compileError = loadstring(source, mod:GetFullName())
		assertf(moduleFunction, "Parsing error for %s: %s", mod:GetFullName(), tostring(compileError))
		compiled[mod] = {
			source = source,
			moduleFunction = moduleFunction,
		}
	end
	loading[mod] = false
	local env = setmetatable({
		script = mod,
		require = hotReload.require,
		_G = globalTable,
	}, {
		__index = getfenv(),
	})
	-- A compiled function's environment is mutable, so always replace it before executing the
	-- chunk. Values and closures returned by a previous run remain attached to that run's own
	-- environment; only the immutable compiled function is shared.
	local success, result = pcall(setfenv(moduleFunction, env))
	if not success then
		loading[mod] = ERR
	end
	assertf(success, "Running error for %s: %s", mod:GetFullName(), tostring(result))
	loading[mod] = result
	return result
end

return hotReload
