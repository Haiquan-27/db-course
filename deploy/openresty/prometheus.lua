--- Minimal lua-resty-prometheus compatible implementation (pure lua).
-- 无外部依赖，基于 ngx.shared.dict 存储。兼容 init/counter/gauge/histogram/inc/set/observe/collect。
-- 为避免 CI 环境 apk/github/luarocks 网络问题，直接 vendor 此文件到镜像（COPY）。
local ngx = ngx
local shared = ngx.shared
local type, ipairs, tostring, tonumber = type, ipairs, tostring, tonumber
local concat, sort = table.concat, table.sort
local sub = string.sub

local Prometheus = {}
Prometheus.__index = Prometheus

local DEFAULT_BUCKETS = {0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

local function labels_str(label_names, label_values, extra)
  local parts = {}
  if label_names then
    for i = 1, #label_names do
      parts[#parts + 1] = label_names[i] .. '="' .. tostring(label_values and label_values[i] or "") .. '"'
    end
  end
  if extra then parts[#parts + 1] = extra end
  return #parts > 0 and concat(parts, ",") or nil
end

local function full_key(name, label_names, label_values, extra)
  local ls = labels_str(label_names, label_values, extra)
  return ls and (name .. "{" .. ls .. "}") or name
end

function Prometheus.init(dict_name)
  local self = setmetatable({}, Prometheus)
  self.dict_name = dict_name or "prometheus_metrics"
  self.dict = shared[self.dict_name]
  return self
end

local Metric = {}
Metric.__index = Metric

local function register(prom, name, help, label_names, typ, buckets)
  local m = setmetatable({}, Metric)
  m.prom = prom
  m.name = name
  m.help = help or ""
  m.label_names = label_names
  m.typ = typ
  m.buckets = (typ == "histogram") and (buckets or DEFAULT_BUCKETS) or nil
  prom.dict:set("__meta__" .. name, (help or "") .. "\t" .. (typ or ""))
  return m
end

function Prometheus:counter(name, help, label_names)
  return register(self, name, help, label_names, "counter")
end

function Prometheus:gauge(name, help, label_names)
  return register(self, name, help, label_names, "gauge")
end

function Prometheus:histogram(name, help, label_names, buckets)
  return register(self, name, help, label_names, "histogram", buckets)
end

function Metric:inc(value, label_values)
  value = tonumber(value) or 1
  if value < 0 then value = 0 end
  self.prom.dict:incr(full_key(self.name, self.label_names, label_values), value, 0)
end

function Metric:set(value, label_values)
  self.prom.dict:set(full_key(self.name, self.label_names, label_values), tonumber(value) or 0)
end

function Metric:observe(value, label_values)
  value = tonumber(value) or 0
  local d = self.prom.dict
  d:incr(full_key(self.name .. "_count", self.label_names, label_values), 1, 0)
  d:incr(full_key(self.name .. "_sum", self.label_names, label_values), value, 0)
  for i = 1, #self.buckets do
    if value <= self.buckets[i] then
      d:incr(full_key(self.name .. "_bucket", self.label_names, label_values, 'le="' .. tostring(self.buckets[i]) .. '"'), 1, 0)
    end
  end
  d:incr(full_key(self.name .. "_bucket", self.label_names, label_values, 'le="+Inf"'), 1, 0)
end

local function base_name(sn)
  return (sn:gsub("_bucket$", ""):gsub("_count$", ""):gsub("_sum$", ""))
end

function Prometheus:collect()
  local d = self.dict
  local keys = d:get_keys(0)
  sort(keys)
  ngx.header.content_type = "text/plain; version=0.0.4"
  local out, seen = {}, {}
  for _, k in ipairs(keys) do
    if sub(k, 1, 2) ~= "__" then
      local v = d:get(k)
      local sn = k:match("^([^{%s]+)")
      local base = base_name(sn)
      if base and not seen[base] then
        seen[base] = true
        local meta = d:get("__meta__" .. base)
        if meta then
          local help, typ = meta:match("^(.*)\t(.*)$")
          if help and #help > 0 then out[#out + 1] = "# HELP " .. base .. " " .. help .. "\n" end
          if typ and #typ > 0 then out[#out + 1] = "# TYPE " .. base .. " " .. typ .. "\n" end
        end
      end
      out[#out + 1] = k .. " " .. tostring(v) .. "\n"
    end
  end
  ngx.print(concat(out))
end

return Prometheus
