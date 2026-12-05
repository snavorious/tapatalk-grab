local urlparse = require("socket.url")
local http = require("socket.http")
local https = require("ssl.https")
local cjson = require("cjson")

local item_dir = os.getenv("item_dir")
local warc_file_base = os.getenv("warc_file_base")
local item_map_raw = os.getenv("item_map") or "{}"
local ok_map, item_map = pcall(cjson.decode, item_map_raw)
if not ok_map or type(item_map) ~= "table" then
  item_map = {}
end

local item_type = nil
local item_value = nil
local item_name = nil
local current_api_url = nil
local current_forum_id = nil

local downloaded = {}
local addedtolist = {}
local abortgrab = false
local killgrab = false
local bad_items = {}
local retry_url = false
local tries = 0

local discovered_outlinks = {}

local function extract_outlinks(text, api_host)
  if not text or text == "" then
    return
  end
  for u in string.gmatch(text, "https?://[^%s<>\"')%]]+") do
    u = string.gsub(u, [=[[%)%.,;:!%?'" ]+$]=], "")
    local host = string.match(u, "^https?://([^/:]+)")
    if host and string.lower(host) ~= string.lower(api_host or "") then
      discovered_outlinks[u] = true
    end
  end
end

local PAGE_SIZE = 50
local seen_topics = {}
local topic_mode_state = {}

abort_item = function(item)
  abortgrab = true
  if not item then
    item = item_name
  end
  if item and not bad_items[item] then
    io.stdout:write("Aborting item " .. tostring(item) .. ".\n")
    io.stdout:flush()
    bad_items[item] = true
  end
end

read_file = function(file)
  if file then
    local f = io.open(file, "rb")
    if not f then
      return nil
    end
    local data = f:read("*all")
    f:close()
    return data
  end
  return nil
end

processed = function(url)
  return downloaded[url] or addedtolist[url] or false
end

local function xml_escape(s)
  s = tostring(s or "")
  s = string.gsub(s, "&", "&amp;")
  s = string.gsub(s, "<", "&lt;")
  s = string.gsub(s, ">", "&gt;")
  return s
end

local function build_get_topic_xml(forum_id, start_num, end_num, mode)
  local parts = {
    '<?xml version="1.0"?>',
    '<methodCall><methodName>get_topic</methodName><params>',
    '<param><value><string>' .. xml_escape(forum_id) .. '</string></value></param>',
    '<param><value><int>' .. tostring(start_num) .. '</int></value></param>',
    '<param><value><int>' .. tostring(end_num) .. '</int></value></param>',
  }
  if mode and mode ~= "" then
    table.insert(parts, '<param><value><string>' .. xml_escape(mode) .. '</string></value></param>')
  end
  table.insert(parts, '</params></methodCall>')
  return table.concat(parts)
end

local function build_get_thread_xml(topic_id, start_num, end_num)
  return table.concat({
    '<?xml version="1.0"?>',
    '<methodCall><methodName>get_thread</methodName><params>',
    '<param><value><string>' .. xml_escape(topic_id) .. '</string></value></param>',
    '<param><value><int>' .. tostring(start_num) .. '</int></value></param>',
    '<param><value><int>' .. tostring(end_num) .. '</int></value></param>',
    '<param><value><boolean>1</boolean></value></param>',
    '</params></methodCall>',
  })
end

find_item = function(url)
  local raw = item_map[url]
  if not raw and string.sub(url, 1, 12) == "item-name://" then
    raw = string.sub(url, 13)
  end
  if raw then
    local api, fid = string.match(raw, "^forum:(.+)|(%d+)$")
    if api and fid then
      return {["type"] = "forum", ["api_url"] = api, ["value"] = fid, ["raw"] = raw}
    end
  end
  return nil
end

set_item = function(url)
  local found = find_item(url)
  if found then
    item_type = found["type"]
    item_value = found["value"]
    current_api_url = found["api_url"]
    current_forum_id = found["value"]
    if found["raw"] ~= item_name then
      abortgrab = false
      retry_url = false
      tries = 0
      item_name = found["raw"]
      seen_topics = {}
      topic_mode_state = {}
      print("Archiving item " .. item_name)
    end
  end
end

allowed = function(url, parenturl)
  if not url or string.match(url, "^mailto:") or string.match(url, "^javascript:") then
    return false
  end
  return string.match(url, "^https?://") ~= nil
end

wget.callbacks.download_child_p = function(urlpos, parent, depth, start_url_parsed, iri, verdict, reason)
  return false
end

local ok_b64, basexx = pcall(require, "basexx")

local function decode_b64(s)
  if ok_b64 and basexx and basexx.from_base64 then
    local ok_dec, res = pcall(basexx.from_base64, s)
    if ok_dec and res then
      return res
    end
  end
  return nil
end

local function extract_balanced_structs(xml)
  local out = {}
  local stack = {}
  local pos = 1
  local n = #xml
  while pos <= n do
    local s_idx = string.find(xml, "<struct>", pos, true)
    local e_idx = string.find(xml, "</struct>", pos, true)
    if not s_idx and not e_idx then
      break
    elseif s_idx and (not e_idx or s_idx < e_idx) then
      table.insert(stack, s_idx)
      pos = s_idx + 8
    else
      if #stack > 0 then
        local start_i = table.remove(stack)
        table.insert(out, string.sub(xml, start_i, e_idx + 8))
      end
      pos = e_idx + 9
    end
  end
  return out
end

local function post_xmlrpc(urls, api_url, xml_body)
  table.insert(urls, {
    url = api_url,
    method = "POST",
    body_data = xml_body,
    headers = {["Content-Type"] = "text/xml"},
  })
end

wget.callbacks.get_urls = function(file, url, is_css, iri)
  local urls = {}
  downloaded[url] = true
  if abortgrab then
    return urls
  end

  if current_api_url and url == current_api_url then
    local body = read_file(file) or ""
    if string.find(body, "<methodResponse>", 1, true) then
      local api_host = string.match(current_api_url, "^https?://([^/:]+)")
      -- get_topic response
      if string.find(body, "<name>topics</name>", 1, true) then
        local total_topics = tonumber(string.match(body, "<name>total_topic_num</name>%s*<value>%s*<i[n4][^>]*>(%d+)</i[n4][^>]*>")) or 0
        local topics_blk = string.match(body, "<name>topics</name>%s*<value>%s*<array>%s*<data>(.-)</data>%s*</array>") or body
        for _, struct_blk in ipairs(extract_balanced_structs(topics_blk)) do
          if string.find(struct_blk, "<name>topic_id</name>", 1, true) or string.find(struct_blk, "<name>real_topic_id</name>", 1, true) then
            local is_moved = string.find(struct_blk, "<name>is_moved</name>%s*<value>%s*<boolean>1</boolean>", 1, false)
            if not is_moved then
              local tid = string.match(struct_blk, "<name>real_topic_id</name>%s*<value>%s*<string>([^<]+)</string>")
                          or string.match(struct_blk, "<name>topic_id</name>%s*<value>%s*<string>([^<]+)</string>")
              if tid and not seen_topics[tid] then
                seen_topics[tid] = {start = 0}
                post_xmlrpc(urls, current_api_url, build_get_thread_xml(tid, 0, PAGE_SIZE - 1))
              end
            end
          end
        end
        -- Paginate current mode if needed
        local mode_key = "mode_idx"
        local st = topic_mode_state[mode_key]
        if st and st.start + PAGE_SIZE < total_topics then
          st.start = st.start + PAGE_SIZE
          post_xmlrpc(urls, current_api_url, build_get_topic_xml(current_forum_id, st.start, st.start + PAGE_SIZE - 1, st.mode))
        elseif st then
          local next_modes = {TOP = "ANN", ANN = ""}
          local nxt = next_modes[st.mode]
          if nxt ~= nil then
            topic_mode_state[mode_key] = {mode = nxt, start = 0}
            post_xmlrpc(urls, current_api_url, build_get_topic_xml(current_forum_id, 0, PAGE_SIZE - 1, nxt))
          end
        end
      -- get_thread response
      elseif string.find(body, "<name>posts</name>", 1, true) then
        local tid = string.match(body, "<name>topic_id</name>%s*<value>%s*<string>([^<]+)</string>")
        local total_posts = tonumber(string.match(body, "<name>total_post_num</name>%s*<value>%s*<i[n4][^>]*>(%d+)</i[n4][^>]*>")) or 0
        if tid and seen_topics[tid] then
          local st = seen_topics[tid]
          if st.start + PAGE_SIZE < total_posts then
            st.start = st.start + PAGE_SIZE
            post_xmlrpc(urls, current_api_url, build_get_thread_xml(tid, st.start, st.start + PAGE_SIZE - 1))
          end
        end
        -- Outlinks from decoded base64 post_content and plain strings
        for b64 in string.gmatch(body, "<name>post_content</name>%s*<value>%s*<base64>([^<]+)</base64>") do
          local dec = decode_b64(b64)
          if dec then
            extract_outlinks(dec, api_host)
          end
        end
        for txt in string.gmatch(body, "<name>post_content</name>%s*<value>%s*<string>([^<]+)</string>") do
          extract_outlinks(txt, api_host)
        end
        -- Publicly viewable attachments (balanced structs handle nested XML-RPC structures)
        for _, att in ipairs(extract_balanced_structs(body)) do
          if string.find(att, "<name>can_view_url</name>%s*<value>%s*<boolean>1</boolean>") then
            local aurl = string.match(att, "<name>url</name>%s*<value>%s*<string>(https?://[^<]+)</string>")
            if aurl then
              aurl = string.gsub(string.gsub(aurl, "&amp;", "&"), " ", "%%20")
              if not processed(aurl) then
                addedtolist[aurl] = true
                table.insert(urls, {url = aurl})
              end
            end
          end
        end
      end
    else
      -- Initial GET of mobiquo.php: seed get_topic starting with mode="TOP"
      topic_mode_state["mode_idx"] = {mode = "TOP", start = 0}
      post_xmlrpc(urls, current_api_url, build_get_topic_xml(current_forum_id, 0, PAGE_SIZE - 1, "TOP"))
    end
  end

  return urls
end

wget.callbacks.write_to_warc = function(url, http_stat)
  local status_code = http_stat["statcode"]
  local url_str = url["url"]
  set_item(url_str)
  if not item_name then
    abort_item()
    return false
  end

  if status_code == 429 or status_code >= 500 or status_code == 0 then
    retry_url = true
    return false
  end
  if status_code ~= 200 then
    return false
  end

  -- Do not record the dummy GET of mobiquo.php; only XML-RPC POST responses and attachments
  if current_api_url and url_str == current_api_url then
    local body = read_file(http_stat["local_file"]) or ""
    if not string.find(body, "<methodResponse>", 1, true) then
      return false
    end
  end

  retry_url = false
  return true
end

wget.callbacks.httploop_result = function(url, err, http_stat)
  local status_code = http_stat["statcode"]
  local url_str = url["url"]
  if killgrab then
    return wget.actions.ABORT
  end
  if string.sub(url_str, 1, 12) == "item-name://" then
    set_item(url_str)
    return wget.actions.EXIT
  end
  set_item(url_str)
  if abortgrab then
    abort_item()
    return wget.actions.EXIT
  end
  if retry_url or status_code == 0 or status_code == 429 or status_code >= 500 then
    retry_url = false
    tries = tries + 1
    if tries > 5 then
      tries = 0
      abort_item()
      return wget.actions.EXIT
    end
    local sleep_time = math.max(2, math.random(
      math.floor(math.pow(2, tries - 0.5)),
      math.floor(math.pow(2, tries))
    ))
    os.execute("sleep " .. sleep_time)
    return wget.actions.CONTINUE
  end
  downloaded[url_str] = true
  tries = 0
  return wget.actions.NOTHING
end

wget.callbacks.finish = function(start_time, end_time, wall_time, numurls, total_downloaded_bytes, total_multi_items)
  local bad_items_file = item_dir .. "/" .. warc_file_base .. "_bad-items.txt"
  local f = io.open(bad_items_file, "w")
  if f then
    for k, _ in pairs(bad_items) do
      f:write(k .. "\n")
    end
    f:close()
  end

  local urls_key = os.getenv("TAPATALK_URLS_BACKFEED_KEY")
  if urls_key and urls_key ~= "" then
    local payload = nil
    local count = 0
    for item, _ in pairs(discovered_outlinks) do
      payload = payload and (payload .. "\0" .. item) or item
      count = count + 1
      if count == 1000 then
        https.request("https://legacy-api.arpa.li/backfeed/legacy/" .. urls_key, payload .. "\0")
        payload = nil
        count = 0
      end
    end
    if payload then
      https.request("https://legacy-api.arpa.li/backfeed/legacy/" .. urls_key, payload .. "\0")
    end
  end
end

wget.callbacks.before_exit = function(exit_status, exit_status_string)
  if killgrab then
    return wget.exits.IO_FAIL
  end
  return exit_status
end
