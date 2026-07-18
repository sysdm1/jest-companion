-- jest-companion inserted this file

local HttpService = game:GetService("HttpService")
local Workspace = game:GetService("Workspace")

-- jest-companion's runner (init.server.luau) stashes the URL of the server that dispatched the
-- current run here. Each Writable captures both values at construction, so a later run cannot
-- redirect an older writer to its endpoint.
local SERVER_URL_ATTRIBUTE = "__JestCompanion_ServerUrl"
local RUN_ID_ATTRIBUTE = "__JestCompanion_RunId"
local WRITE_COUNT_ATTRIBUTE = "__JestCompanion_WriteCount"
local WRITE_COMPLETED_ATTRIBUTE = "__JestCompanion_WriteCompleted"
local WRITE_ERROR_ATTRIBUTE = "__JestCompanion_WriteError"

export type Writeable = {
	isTTY: boolean?,
	_serverUrl: string,
	_runId: string,
}

local Writeable = {}
Writeable.__index = Writeable

function Writeable.new(options: { write: (data: string) -> () }?): Writeable
	assert(
		options == nil or options.write == nil,
		"jest-companion does not support providing a `write` function to Writable"
	)
	local self = setmetatable({}, Writeable)
	self.isTTY = true
	self._serverUrl = Workspace:GetAttribute(SERVER_URL_ATTRIBUTE) or "http://127.0.0.1:28860"
	self._runId = assert(Workspace:GetAttribute(RUN_ID_ATTRIBUTE), "jest-companion run ID is missing")
	return (self :: any) :: Writeable
end

function Writeable:write(data: string)
	-- Assign sequence numbers before yielding. Requests may finish out of order, but the broker
	-- buffers by sequence and /results names the exact count it must receive before completion.
	local sequence = (Workspace:GetAttribute(WRITE_COUNT_ATTRIBUTE) or 0) + 1
	Workspace:SetAttribute(WRITE_COUNT_ATTRIBUTE, sequence)
	task.spawn(function()
		local delivered = false
		local lastError = "unknown write failure"
		for attempt = 1, 5 do
			local requestSuccess, responseOrErr = pcall(function()
				return HttpService:RequestAsync({
					Url = `{self._serverUrl}/write`,
					Method = "POST",
					Body = data,
					Headers = {
						["Content-Type"] = "text/plain",
						["X-Jest-Companion-Run-Id"] = self._runId,
						["X-Jest-Companion-Write-Sequence"] = tostring(sequence),
					},
					Compress = Enum.HttpCompression.None,
				})
			end)
			if requestSuccess and responseOrErr.Success then
				delivered = true
				break
			elseif requestSuccess then
				lastError = `Server rejected write: {responseOrErr.StatusCode}\n{responseOrErr.Body}`
			else
				lastError = tostring(responseOrErr)
			end
			if attempt < 5 then
				task.wait(0.1 * 2 ^ (attempt - 1))
			end
		end

		-- A retired writer may finish after another run starts. Its immutable run ID makes the broker
		-- reject it; don't mutate the new run's drain counters.
		if Workspace:GetAttribute(RUN_ID_ATTRIBUTE) ~= self._runId then
			return
		end

		if not delivered then
			Workspace:SetAttribute(WRITE_ERROR_ATTRIBUTE, lastError)
		end
		Workspace:SetAttribute(WRITE_COMPLETED_ATTRIBUTE, (Workspace:GetAttribute(WRITE_COMPLETED_ATTRIBUTE) or 0) + 1)
	end)
end

return {
	Writeable = Writeable,
}
