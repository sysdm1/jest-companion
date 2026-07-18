function pathToInstance(path: string): Instance?
	local parts = path:split("/")
	if #parts == 0 or parts[1] == "" then
		return nil
	end

	local success, service = pcall(game.GetService, game, parts[1])
	if not success then
		return nil
	end
	local instance: Instance? = service
	for i = 2, #parts do
		if not instance then
			return nil
		end

		instance = instance:FindFirstChild(parts[i])
	end

	return instance
end

return pathToInstance
