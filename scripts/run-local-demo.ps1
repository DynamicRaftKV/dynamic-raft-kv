param(
    [switch]$EnableFaults
)

$ErrorActionPreference = 'Stop'
if ($EnableFaults) {
    $env:RAFTKV_DEMO_FAULTS = '1'
}
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

$DataDir = Join-Path $RepoRoot 'data\demo-cluster'
New-Item -ItemType Directory -Force -Path $DataDir | Out-Null

$RaftKV = Join-Path $RepoRoot 'bin\raftkv.exe'
if (-not (Test-Path $RaftKV)) {
    throw "Missing $RaftKV. Build with: go build -o bin/raftkv.exe ./cmd/raftkv"
}

function Test-TcpPortAvailable([int]$Port) {
    $listener = $null
    try {
        $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, $Port)
        $listener.Start()
        return $true
    }
    catch {
        return $false
    }
    finally {
        if ($null -ne $listener) {
            $listener.Stop()
        }
    }
}

$ThreeNodeConfig = Join-Path $DataDir 'three-node.json'
$DemoNodesConfig = Join-Path $DataDir 'demo-nodes.json'
$PortStateFile = Join-Path $DataDir 'ports.json'

if (-not (Test-Path $PortStateFile)) {
    $useDefaultGrpc = $true
    foreach ($p in @(9080, 9101, 9102, 9103, 9104)) {
        if (-not (Test-TcpPortAvailable $p)) {
            $useDefaultGrpc = $false
            break
        }
    }
    $grpcBase = if ($useDefaultGrpc) { 9100 } else { 19100 }
    $demoGrpcPort = if ($useDefaultGrpc) { 9080 } else { 19080 }

    $utf8NoBom = [System.Text.UTF8Encoding]::new($false)
    $threeNodeObj = @{
        peers = @(
            foreach ($i in 1..3) {
                @{
                    id = "node$i"
                    grpc_address = "127.0.0.1:$($grpcBase + $i)"
                    http_address = "http://127.0.0.1:$((8100 + $i))"
                    learner = $false
                }
            }
        )
    }
    $demoNodesObj = @{
        peers = @(
            foreach ($i in 1..4) {
                $peer = @{
                    id = "node$i"
                    grpc_address = "127.0.0.1:$($grpcBase + $i)"
                    http_address = "http://127.0.0.1:$((8100 + $i))"
                }
                if ($i -eq 4) { $peer.learner = $true }
                $peer
            }
        )
    }
    $portsObj = @{
        grpc_base = $grpcBase
        demo_grpc = $demoGrpcPort
    }
    [System.IO.File]::WriteAllText($ThreeNodeConfig, ($threeNodeObj | ConvertTo-Json -Depth 4), $utf8NoBom)
    [System.IO.File]::WriteAllText($DemoNodesConfig, ($demoNodesObj | ConvertTo-Json -Depth 4), $utf8NoBom)
    [System.IO.File]::WriteAllText($PortStateFile, ($portsObj | ConvertTo-Json), $utf8NoBom)
}

$ports = Get-Content -Raw $PortStateFile | ConvertFrom-Json
$grpcBase = [int]$ports.grpc_base
$demoGrpcPort = [int]$ports.demo_grpc

$ThreeNodeRel = 'data/demo-cluster/three-node.json'
$DemoNodesRel = 'data/demo-cluster/demo-nodes.json'

$procs = @()
try {
    $demoArgs = @(
        '--demo',
        '--demo-cluster-config', $DemoNodesRel,
        '--http-addr', '127.0.0.1:8080',
        '--grpc-addr', "127.0.0.1:$demoGrpcPort",
        '--demo-node-seed', $ThreeNodeRel,
        '--demo-node-dir', 'data/demo-managed',
        '--demo-seed-data-dir', 'data/demo-cluster'
    )
    $demoProc = Start-Process -FilePath $RaftKV -ArgumentList $demoArgs -WorkingDirectory $RepoRoot `
        -NoNewWindow -PassThru `
        -RedirectStandardOutput (Join-Path $DataDir 'console.out.log') `
        -RedirectStandardError (Join-Path $DataDir 'console.log')
    $procs += $demoProc
    Set-Content -Path (Join-Path $DataDir 'console.pid') -Value $demoProc.Id

    Write-Host 'Local console: http://127.0.0.1:8080/demo/#cluster'
    Write-Host 'Standalone UI: http://127.0.0.1:8080/demo/'
    Write-Host "Backend nodes: http://127.0.0.1:8101 .. http://127.0.0.1:8104 (gRPC $($grpcBase + 1) .. $($grpcBase + 4))"
    Write-Host 'Node logs and PID files: data/demo-cluster/'

    while ($true) {
        foreach ($p in $procs) {
            $p.Refresh()
            if ($p.HasExited) {
                throw "Process $($p.Id) exited unexpectedly with code $($p.ExitCode). Check data/demo-cluster/*.log"
            }
        }
        Start-Sleep -Milliseconds 500
    }
}
finally {
    foreach ($p in $procs) {
        if ($null -ne $p -and -not $p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
}
