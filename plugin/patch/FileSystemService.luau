-- jest-companion inserted this file

local HttpService = game:GetService("HttpService")
local Workspace = game:GetService("Workspace")

local FileSystemService = {}

-- jest-companion's runner (init.server.luau) stashes the URL of the server that dispatched the
-- current run here. This module is hot-loaded once per run, so capture an immutable context now.
local serverUrl = Workspace:GetAttribute("__JestCompanion_ServerUrl") or "http://127.0.0.1:28860"
local runId = assert(Workspace:GetAttribute("__JestCompanion_RunId"), "jest-companion run ID is missing")
local fsUrl = serverUrl .. "/fs"

local function encodeSegments(p)
	local parts = string.split(p, "/")
	for i, seg in parts do
		parts[i] = HttpService:UrlEncode(seg)
	end
	return table.concat(parts, "/")
end

local function request(op, method, path, body)
	local encoded = encodeSegments(path)
	local url
	if op == "file" then
		url = `{fsUrl}/file/{encoded}`
	elseif op == "dir" then
		url = `{fsUrl}/dir/{encoded}`
	elseif op == "exists" then
		url = `{fsUrl}/exists/{encoded}`
	else
		error(`unknown op {op}`)
	end

	local response = HttpService:RequestAsync({
		Url = url,
		Method = method,
		Body = body,
		Headers = {
			["Content-Type"] = "text/plain",
			["X-Jest-Companion-Run-Id"] = runId,
		},
		Compress = Enum.HttpCompression.None,
	})

	if not response.Success then
		error(`Server rejected filesystem op: {response.StatusCode}\n{response.Body}`)
	end

	return response
end

function FileSystemService:WriteFile(path, contents)
	request("file", "PUT", path, contents)
end

function FileSystemService:CreateDirectories(path)
	request("dir", "PUT", path)
end

function FileSystemService:Exists(path)
	local resp = request("exists", "GET", path)
	return resp.Success
end

function FileSystemService:Remove(path)
	request("file", "DELETE", path)
end

function FileSystemService:IsRegularFile(path)
	return self:Exists(path)
end

return FileSystemService
