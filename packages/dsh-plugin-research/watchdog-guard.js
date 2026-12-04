import path from 'node:path'

const ALLOWED_GATEWAY_TOOLS = new Set([
  'read_watchdog_state',
  'apply_watchdog_action',
  'read_research_evidence',
  'read_shared_memory',
  'send_research_message',
  'todo_write',
  'web_search',
  'web_fetch',
])

const PATH_KEYS = new Set([
  'path',
  'file_path',
  'filePath',
  'target_path',
  'targetPath',
  'directory',
  'dir',
  'cwd',
  'root',
  'source',
  'destination',
  'paths',
  'files',
])

const WRITE_TOOL_RE = /write|edit|patch|delete|remove|unlink|move|rename|mkdir|create|replace|append|copy/i
const SHELL_TOOL_EXACT = new Set(['pwsh', 'bash', 'shell', 'exec', 'run_command', 'command'])
const IS_WINDOWS = process.platform === 'win32'

function normalizeForCompare(rawPath, baseDir) {
  if (typeof rawPath !== 'string' || !rawPath.trim()) return null
  const resolved = baseDir ? path.resolve(baseDir, rawPath.trim()) : path.resolve(rawPath.trim())
  const rootLen = path.parse(resolved).root.length
  let trimmed = resolved
  while (trimmed.length > rootLen && (trimmed.endsWith('\\') || trimmed.endsWith('/'))) {
    trimmed = trimmed.slice(0, -1)
  }
  return IS_WINDOWS ? trimmed.toLowerCase() : trimmed
}

function isWithin(candidateNorm, rootNorm) {
  if (!candidateNorm || !rootNorm) return false
  if (candidateNorm === rootNorm) return true
  const prefix = rootNorm.endsWith(path.sep) ? rootNorm : rootNorm + path.sep
  return candidateNorm.startsWith(prefix)
}

function parseArguments(raw) {
  if (typeof raw === 'string') {
    try {
      const parsed = JSON.parse(raw)
      return parsed && typeof parsed === 'object' ? parsed : {}
    } catch {
      return {}
    }
  }
  return raw && typeof raw === 'object' ? raw : {}
}

function collectPaths(value, insidePathKey = false, results = []) {
  if (value == null) return results
  if (typeof value === 'string') {
    if (insidePathKey && value.trim()) results.push(value.trim())
    return results
  }
  if (Array.isArray(value)) {
    for (const item of value) collectPaths(item, insidePathKey, results)
    return results
  }
  if (typeof value === 'object') {
    for (const [key, entry] of Object.entries(value)) {
      collectPaths(entry, PATH_KEYS.has(key), results)
    }
  }
  return results
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

function commandReferencesDir(dirNorm, command) {
  const forward = dirNorm.replace(/\\/g, '/')
  const backward = dirNorm.replace(/\//g, '\\')
  const variants = forward === backward ? [forward] : [forward, backward]
  return variants.some(variant => {
    const pattern = new RegExp('(?:^|[\\s"\'=:(])' + escapeRegExp(variant) + '(?=$|[\\s"\'`;|&)/\\\\])', 'i')
    return pattern.test(command)
  })
}

export function createWatchdogGuard(env = process.env) {
  const cleanEnvDir = key => normalizeForCompare(env?.[key])
  const dataDir = cleanEnvDir('AUTORESEARCH_WATCHDOG_DATA_DIR')
  const repoRoot = cleanEnvDir('AUTORESEARCH_WATCHDOG_REPO_ROOT')
  const workspaceDir = cleanEnvDir('AUTORESEARCH_WATCHDOG_WORKSPACE')
  const inputDir = cleanEnvDir('AUTORESEARCH_WATCHDOG_INPUT_DIR')
  const allowedRoots = [dataDir, repoRoot, workspaceDir, inputDir].filter(Boolean)
  const forbiddenDirs = dataDir
    ? [normalizeForCompare(path.join(dataDir, 'credentials')), normalizeForCompare(path.join(dataDir, 'control'))]
    : []
  const defaultBaseDir = (env?.AUTORESEARCH_WATCHDOG_WORKSPACE || env?.AUTORESEARCH_WATCHDOG_REPO_ROOT
    || env?.AUTORESEARCH_WATCHDOG_DATA_DIR || '').trim() || process.cwd()

  const validatePath = (rawPath, baseDir, toolName) => {
    const candidate = normalizeForCompare(rawPath, baseDir)
    if (!candidate) return undefined
    if (candidate.endsWith('.dpapi')) return 'Watch Dog cannot access encrypted credential files'
    if (forbiddenDirs.some(dir => isWithin(candidate, dir))) {
      return 'Watch Dog cannot access credentials or control directories'
    }
    if (!dataDir) {
      const segments = candidate.split(/[\\/]+/).filter(Boolean)
      if (segments.some(segment => segment === 'credentials' || segment === 'control')) {
        return 'Watch Dog cannot access credentials or control directories'
      }
    }
    if (allowedRoots.length > 0 && !allowedRoots.some(root => isWithin(candidate, root))) {
      return 'Path is outside the allowed Watch Dog scope'
    }
    if (inputDir && WRITE_TOOL_RE.test(toolName)) {
      const inWritable = (dataDir && isWithin(candidate, dataDir)) || (workspaceDir && isWithin(candidate, workspaceDir))
      if (isWithin(candidate, inputDir) && !inWritable) {
        return 'Watch Dog cannot modify the read-only input directory'
      }
    }
    return undefined
  }

  const validateShellCommand = command => {
    const lower = command.toLowerCase()
    if (/(?:^|[\s"'`=:(/\\])(?:credentials|control)[/\\]/i.test(command)
      || forbiddenDirs.some(dir => commandReferencesDir(dir, command))) {
      return 'Watch Dog shell command cannot reference credentials or control directories'
    }
    if (lower.includes('.dpapi') || lower.includes('cryptunprotectdata') || lower.includes('autoresearch_session_token')) {
      return 'Watch Dog shell command cannot access credentials or session secrets'
    }
    return undefined
  }

  return execution => {
    const name = String(execution?.name || '')
    if (ALLOWED_GATEWAY_TOOLS.has(name)) return undefined
    const args = parseArguments(execution?.arguments ?? execution?.args ?? execution?.input)
    let baseDir = defaultBaseDir
    if (typeof args.cwd === 'string' && args.cwd.trim()) {
      const cwdReason = validatePath(args.cwd, defaultBaseDir, name)
      if (cwdReason) return cwdReason
      baseDir = path.resolve(defaultBaseDir, args.cwd.trim())
    }
    for (const rawPath of collectPaths(args)) {
      const reason = validatePath(rawPath, baseDir, name)
      if (reason) return reason
    }
    const lowerName = name.toLowerCase()
    if (SHELL_TOOL_EXACT.has(lowerName) || lowerName.includes('pwsh') || lowerName.includes('bash')) {
      const command = args.command ?? args.cmd ?? args.script
      if (typeof command === 'string' && command) {
        const commandReason = validateShellCommand(command)
        if (commandReason) return commandReason
      }
    }
    return undefined
  }
}
