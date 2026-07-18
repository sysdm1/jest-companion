local originalLoadstring = loadstring
local compilationCount = 0

loadstring = function(...)
	compilationCount += 1
	return originalLoadstring(...)
end

local hotReload = require("../plugin/hotReload")
local fakeModule = {
	Source = [[
		_G.executions = (_G.executions or 0) + 1
		moduleGlobal = {}
		return {
			execution = _G.executions,
			script = script,
			moduleGlobal = moduleGlobal,
			getModuleGlobal = function()
				return moduleGlobal
			end,
		}
	]],
	GetFullName = function()
		return "Fake.HotReloadTarget"
	end,
}

local first = hotReload.require(fakeModule :: any)
assert(first.execution == 1)
assert(first.script == fakeModule)
assert(compilationCount == 1)

hotReload.flush()
local second = hotReload.require(fakeModule :: any)
assert(second.execution == 1, "flush must discard exports and the previous run's global state")
assert(second ~= first, "the cached chunk must execute again and return fresh exports")
assert(second.script == fakeModule, "the reused chunk must receive a fresh script environment")
assert(second.moduleGlobal ~= first.moduleGlobal, "each execution must receive fresh module globals")
assert(
	first.getModuleGlobal() == first.moduleGlobal,
	"reusing the top-level chunk must not retarget closures returned by the previous execution"
)
assert(compilationCount == 1, "unchanged Source should reuse the compiled function")

fakeModule.Source = "return { execution = 2, script = script }"
hotReload.flush()
local changed = hotReload.require(fakeModule :: any)
assert(changed.execution == 2)
assert(changed.script == fakeModule)
assert(compilationCount == 2, "changed Source must compile a new function")

loadstring = originalLoadstring
print("hotReload compiled-function cache harness passed")
