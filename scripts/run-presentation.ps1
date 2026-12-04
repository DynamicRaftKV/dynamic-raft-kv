$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$root = 'data/presentation'
New-Item -ItemType Directory -Force $root | Out-Null
$config = Join-Path $root 'peers.json'
if (-not (Test-Path $config)) {
    $ports = @()
    try {
        $peers = foreach ($i in 1..3) {
            $pair = foreach ($kind in 1..2) {
                $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
                $listener.Start()
                $ports += $listener
                $listener.LocalEndpoint.Port
            }
            @{ id = "node$i"; http_address = "http://127.0.0.1:$($pair[0])"; grpc_address = "127.0.0.1:$($pair[1])" }
        }
        [IO.File]::WriteAllText((Join-Path (Resolve-Path $root) 'peers.json'), (@{peers=$peers} | ConvertTo-Json -Depth 4), [Text.UTF8Encoding]::new($false))
    } finally { foreach ($listener in $ports) { $listener.Stop() } }
}
$binary = Join-Path $root 'raftkv-stage.exe'
go build -o $binary ./cmd/raftkv
if ($LASTEXITCODE -ne 0) { throw 'Presentation build failed' }
$env:RAFTKV_DEMO_FAULTS = '1'
$env:RAFTKV_PRESENTATION_ELECTION = 'slow'
& $binary --demo --demo-cluster-config $config --demo-node-seed $config --demo-node-dir "$root/managed" --demo-seed-data-dir "$root/nodes" --http-addr 127.0.0.1:8088 --grpc-addr 127.0.0.1:0
exit $LASTEXITCODE
