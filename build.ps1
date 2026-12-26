<#
.SYNOPSIS
  编译 UpstreamOps 的前端（Vite）与后端（Go），并生成可部署的单一二进制。
.DESCRIPTION
  1. 在 frontend/ 下执行 pnpm install 与 pnpm build，产物写入 web/dist（被 Go 嵌入）。
  2. 在仓库根目录执行 go build，把 web/dist 一并嵌入，输出到 bin/ 目录。
.PARAMETER BinaryName
  输出二进制文件名（不含扩展名）。默认 upstream-ops。
.PARAMETER SkipFrontend
  跳过前端构建（仅重新编译后端）。
.PARAMETER GoOutDir
  Go 二进制输出目录。默认 ./bin。
.EXAMPLE
  .\build.ps1
  .\build.ps1 -SkipFrontend          # 仅后端
  .\build.ps1 -BinaryName server     # 自定义名称
#>

[CmdletBinding()]
param(
    [string] $BinaryName = "upstream-ops",
    [string] $GoOutDir   = "bin",
    [switch] $SkipFrontend
)

$ErrorActionPreference = "Stop"

# 脚本所在目录（仓库根）
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$FrontendDir = Join-Path $Root "frontend"
$WebDistDir  = Join-Path $Root "web" "dist"
$GoOutDirFull = Join-Path $Root $GoOutDir

function Run($Name, $Command, $CmdArgs, $WorkDir) {
    Write-Host "==> [$Name] $Command $($CmdArgs -join ' ')" -ForegroundColor Cyan
    Write-Host "    (cwd=$(Resolve-Path $WorkDir))" -ForegroundColor DarkGray
    Push-Location $WorkDir
    try {
        & $Command @CmdArgs
        if ($LASTEXITCODE -ne 0) {
            throw "$Name 失败（退出码 $LASTEXITCODE）"
        }
    } finally {
        Pop-Location
    }
}

# ---- 1. 前端 ----
if (-not $SkipFrontend) {
    if (-not (Test-Path $FrontendDir)) {
        throw "找不到前端目录：$FrontendDir"
    }

    # 解析包管理器：优先 pnpm（项目默认），否则退回 npm。
    $PkgMgr = $null
    if (Get-Command pnpm -ErrorAction SilentlyContinue) {
        $PkgMgr = "pnpm"
    } elseif (Get-Command npm -ErrorAction SilentlyContinue) {
        $PkgMgr = "npm"
        Write-Host "未检测到 pnpm，使用 npm 回退（建议用 pnpm 以匹配 pnpm-lock.yaml）。" -ForegroundColor Yellow
    } else {
        throw "未找到 pnpm 或 npm，请先安装 Node.js 包管理器。"
    }

    if ($PkgMgr -eq "pnpm") {
        Run "install" $PkgMgr @("install", "--frozen-lockfile") $FrontendDir
    } else {
        Run "install" $PkgMgr @("install") $FrontendDir
    }
    Run "build" $PkgMgr @("run", "build") $FrontendDir

    if (-not (Test-Path (Join-Path $WebDistDir "index.html"))) {
        throw "前端构建后未找到 web/dist/index.html，请检查 vite 配置"
    }
    Write-Host "前端构建完成 -> $WebDistDir" -ForegroundColor Green
} else {
    Write-Host "跳过前端构建（SkipFrontend）" -ForegroundColor Yellow
}

# ---- 2. 后端 ----
New-Item -ItemType Directory -Force -Path $GoOutDirFull | Out-Null

# 版本信息注入（可选）：取 git describe，失败则留空
$Version = ""
try {
    $Version = (git -C $Root describe --tags --always 2>$null).Trim()
} catch { }

$ExeExt = if ($env:GOEXE) { $env:GOEXE } elseif ((go env GOEXE 2>$null)) { (go env GOEXE) } else { "" }
$OutputPath = Join-Path $GoOutDirFull "$BinaryName$ExeExt"

$Ldflags = "-s -w"
if ($Version) {
    $Ldflags += " -X main.version=$Version"
}

Run "go-build" "go" @("build", "-trimpath", "-ldflags", $Ldflags, "-o", $OutputPath, "./cmd/server") $Root

Write-Host "后端构建完成 -> $OutputPath" -ForegroundColor Green
Write-Host "构建全部完成。" -ForegroundColor Green
